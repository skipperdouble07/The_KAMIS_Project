"""Spark transform tests (local Spark). The end-to-end test also needs KAMIS_TEST_PG_DSN and KAMIS_JDBC_JAR."""

import os
from datetime import datetime, timezone
from decimal import Decimal

import pytest

pyspark = pytest.importorskip("pyspark")

from kamis_pipeline import STAGING_COLUMNS  # noqa: E402
from kamis_pipeline.extract import read_export  # noqa: E402
from tests.conftest import RICE, WHEAT_PAGES  # noqa: E402

T1 = datetime(2026, 12, 9, 6, 0, tzinfo=timezone.utc)
T2 = datetime(2026, 12, 10, 6, 0, tzinfo=timezone.utc)


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    builder = SparkSession.builder.master("local[2]").appName("kamis-tests").config(
        "spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "4").config(
        "spark.ui.enabled", "false")
    if os.environ.get("KAMIS_JDBC_JAR"):
        builder = builder.config("spark.jars", os.environ["KAMIS_JDBC_JAR"])
    s = builder.getOrCreate()
    yield s
    s.stop()


def staged_df(spark, rows):
    """rows: (raw 10-tuple, product_id, page, row, run_id, loaded_at)"""
    from pyspark.sql.types import IntegerType, StringType, StructField, StructType, TimestampType

    schema = StructType(
        [StructField(c, StringType()) for c in STAGING_COLUMNS]
        + [StructField("product_id", IntegerType()), StructField("source_page", IntegerType()),
           StructField("source_row", IntegerType()), StructField("run_id", StringType()),
           StructField("loaded_at", TimestampType())]
    )
    return spark.createDataFrame([tuple(r[0]) + tuple(r[1:]) for r in rows], schema)


def raw(market="Ahero", wholesale="165.00/Kg", retail="175.00/Kg", supply="35000", date="2026-12-09",
        classification="IRR", county="Kisumu"):
    return ("Rice", classification, "-", "-", market, wholesale, retail, supply, county, date)


def test_clean_parses_values(spark):
    from kamis_pipeline.spark.transform import clean

    df = staged_df(spark, [
        (raw(), 4, 1, 1, "r1", T1),
        (("Wheat", "-", " - ", "-", "  Cheptiret -  Uasin Gishu ", "1,050.50/Kg", " - ", None, "Uasin-Gishu", "2011-03-14"), 3, 1, 2, "r1", T1),
        (raw(wholesale="abc", supply="n/a", date="14/03/2011"), 4, 1, 3, "r1", T1),
    ])
    out = {r.source_row: r for r in clean(df).collect()}
    a = out[1]
    assert (a.wholesale_price, a.wholesale_unit, a.retail_price, a.supply_volume) == (
        Decimal("165.00"), "Kg", Decimal("175.00"), Decimal("35000.00"))
    assert str(a.price_date) == "2026-12-09" and a.grade == "N/A" and a.key_valid
    b = out[2]
    assert b.market == "Cheptiret - Uasin Gishu" and b.classification == "N/A"
    assert b.wholesale_price == Decimal("1050.50") and b.retail_price is None and b.supply_volume is None
    assert b.parse_issues == []
    c = out[3]
    assert c.wholesale_price is None and c.price_date is None and not c.key_valid
    assert set(c.parse_issues) == {"unparseable_wholesale", "unparseable_supply_volume"}


def test_build_batches_dedup_conflicts_and_flags(spark):
    from kamis_pipeline.spark.transform import build_batches

    df = staged_df(spark, [
        (raw(), 4, 1, 1, "r1", T1),
        (raw(), 4, 1, 2, "r1", T1),                       # exact duplicate -> collapsed
        (raw(market="Embu Town", supply="5000"), 4, 1, 3, "r1", T1),
        (raw(market="Embu Town", supply="9000"), 4, 1, 4, "r1", T1),  # same key, other value -> dropped
        (raw(market="Nyakwere", wholesale="51.00/Kg", county="Homa-bay"), 4, 1, 5, "r1", T1),
        (raw(market="Maua", wholesale="56.67/Kg", retail="50.00/Kg", county="Meru"), 4, 1, 6, "r1", T1),
        (raw(date="bad"), 4, 1, 7, "r1", T1),             # invalid key
    ])
    b = build_batches(df)
    fact = {r.market: r for r in b["fact"].collect()}
    assert set(fact) == {"Ahero", "Embu Town", "Nyakwere", "Maua"}
    assert fact["Embu Town"].supply_volume == Decimal("5000.00") and fact["Embu Town"].dq_flag == "duplicate_key"
    assert fact["Ahero"].duplicate_count == 2 and fact["Ahero"].source_row == 1 and fact["Ahero"].dq_flag is None
    assert fact["Nyakwere"].dq_flag == "retail_gt_ratio_x_wholesale"
    assert fact["Maua"].dq_flag == "wholesale_gt_retail,fractional_price"
    q = b["quarantine"].collect()
    assert sorted((r.market, r.reason) for r in q) == [
        ("Ahero", "invalid_key"), ("Embu Town", "duplicate_key_dropped")]
    dropped = [r for r in q if r.reason == "duplicate_key_dropped"][0]
    assert dropped.supply_volume == Decimal("9000.00") and dropped.source_row == 4
    assert b["counts"] == {"staging_rows": 7, "candidate_rows": 6, "distinct_rows": 5, "business_keys": 4,
                           "duplicate_keys": 1, "invalid_key_rows": 1}


def test_latest_run_wins(spark):
    from kamis_pipeline.spark.transform import build_batches

    df = staged_df(spark, [
        (raw(supply="100"), 4, 1, 1, "r1", T1),
        (raw(supply="200"), 4, 1, 1, "r2", T2),
        (raw(market="Embu Town"), 4, 1, 2, "r1", T1),
    ])
    fact = {r.market: r for r in build_batches(df)["fact"].collect()}
    assert fact["Ahero"].supply_volume == Decimal("200.00") and fact["Ahero"].run_id == "r2"
    assert fact["Embu Town"].run_id == "r1"


def test_duplicate_key_keeps_first_listed_variant(spark):
    """A newer run that only reached the first variant (stopped before the next page) agrees with
    the older full run: the first listed variant is the fact either way."""
    from kamis_pipeline.spark.transform import build_batches

    full = [(raw(supply="100"), 4, 1, 3000, "r1", T1), (raw(supply="200"), 4, 2, 1, "r1", T1)]
    b1 = build_batches(staged_df(spark, full))
    assert [(r.supply_volume, r.dq_flag) for r in b1["fact"].collect()] == [(Decimal("100.00"), "duplicate_key")]
    assert [(r.supply_volume, r.reason) for r in b1["quarantine"].collect()] == [
        (Decimal("200.00"), "duplicate_key_dropped")]
    b2 = build_batches(staged_df(spark, full + [(raw(supply="100"), 4, 1, 3000, "r2", T2)]))
    assert [(r.supply_volume, r.run_id) for r in b2["fact"].collect()] == [(Decimal("100.00"), "r2")]


def test_wheat_fixture_counts(spark):
    from kamis_pipeline.spark.transform import build_batches

    rows = []
    for page, path in enumerate(WHEAT_PAGES, start=1):
        rows += [(r, 3, page, n, "r1", T1) for n, r in enumerate(read_export(path).rows, start=1)]
    c = build_batches(staged_df(spark, rows))["counts"]
    assert c["staging_rows"] == 6926 and c["candidate_rows"] == 6926
    assert c["distinct_rows"] == 6559  # the 367 exact duplicates collapse
    assert c["invalid_key_rows"] == 0


@pytest.mark.skipif(not (os.environ.get("KAMIS_TEST_PG_DSN") and os.environ.get("KAMIS_JDBC_JAR")),
                    reason="needs KAMIS_TEST_PG_DSN and KAMIS_JDBC_JAR")
def test_end_to_end_transform_is_idempotent(spark, pg_conn, run_id, monkeypatch):
    import psycopg2.extensions as ext

    from kamis_pipeline.load_staging import load_page
    from kamis_pipeline.spark import transform

    dsn = ext.parse_dsn(os.environ["KAMIS_TEST_PG_DSN"])
    for k, v in {"KAMIS_PG_HOST": dsn.get("host", "localhost"), "KAMIS_PG_PORT": dsn.get("port", "5432"),
                 "KAMIS_PG_DB": dsn["dbname"], "KAMIS_PG_USER": dsn["user"],
                 "KAMIS_PG_PASSWORD": dsn.get("password", "")}.items():
        monkeypatch.setenv(k, v)
    monkeypatch.setattr(transform, "build_spark", lambda *a: spark)
    monkeypatch.setattr(spark, "stop", lambda: None)

    for page, path in enumerate(WHEAT_PAGES, start=1):
        load_page(pg_conn, read_export(path), 3, page, run_id, str(path))
    load_page(pg_conn, read_export(RICE), 4, 1, run_id, str(RICE))
    first = transform.run(run_id, rebuild=False)

    def count(sql):
        with pg_conn, pg_conn.cursor() as cur:
            cur.execute(sql)
            return cur.fetchone()[0]

    facts = count("SELECT count(*) FROM warehouse.fact_market_price")
    quarantined = count("SELECT count(*) FROM warehouse.quarantine_market_price")
    assert facts == first["fact_rows"] and quarantined == first["quarantine_rows"]
    assert first["business_keys"] == first["fact_rows"] and first["duplicate_keys"] > 0

    second = transform.run(run_id, rebuild=False)  # rerun: same result, no duplicates
    assert count("SELECT count(*) FROM warehouse.fact_market_price") == facts
    assert count("SELECT count(*) FROM warehouse.quarantine_market_price") == quarantined
    assert second["fact_rows"] == first["fact_rows"]

    rebuilt = transform.run(None, rebuild=True)
    assert rebuilt["fact_rows"] == first["fact_rows"]
    assert count("SELECT count(*) FROM warehouse.fact_market_price") == facts

    # A newer run re-stages Wheat page 1; then the older run is rerun (e.g. cleared in Airflow).
    # The older run must not overwrite or re-quarantine keys the newer run owns.
    def snapshot():
        return (
            count("SELECT md5(string_agg(row(product_id, classification_id, market_id, date_key, wholesale_price,"
                  " retail_price, supply_volume, dq_flag, duplicate_count, run_id, source_page, source_row)::text,"
                  " '|' ORDER BY product_id, classification_id, market_id, date_key)) FROM warehouse.fact_market_price"),
            count("SELECT md5(string_agg(row(product_id, classification, market, county, price_date, wholesale_price,"
                  " retail_price, supply_volume, reason, run_id, source_page, source_row)::text, '|'"
                  " ORDER BY run_id, product_id, source_page, source_row)) FROM warehouse.quarantine_market_price"),
        )

    newer = run_id + "_next"
    load_page(pg_conn, read_export(WHEAT_PAGES[0]), 3, 1, newer, "next")
    transform.run(newer, rebuild=False)
    after_newer = snapshot()
    assert count(f"SELECT count(*) FROM warehouse.fact_market_price WHERE run_id = '{newer}'") > 0
    transform.run(run_id, rebuild=False)
    assert snapshot() == after_newer
    transform.run(None, rebuild=True)
    assert snapshot() == after_newer
