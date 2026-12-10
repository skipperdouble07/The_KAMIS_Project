"""PySpark job: staging.kamis_market_prices -> warehouse star schema.

    spark-submit kamis_pipeline/spark/transform.py --run-id <run_id>     # rows staged by one run
    spark-submit kamis_pipeline/spark/transform.py --rebuild              # recompute from all staging

Connection settings come from KAMIS_PG_HOST, KAMIS_PG_PORT, KAMIS_PG_DB, KAMIS_PG_USER and
KAMIS_PG_PASSWORD. The PostgreSQL JDBC driver jar must be on the Spark classpath
(KAMIS_JDBC_JAR or --jars).
"""

from __future__ import annotations

import argparse
import logging
import os
from datetime import datetime, timezone

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

log = logging.getLogger("kamis_transform")

KEY_COLS = ["product_id", "classification", "grade", "sex", "market", "county", "price_date"]
VALUE_COLS = ["wholesale_price", "wholesale_unit", "retail_price", "retail_unit", "supply_volume"]
NOT_APPLICABLE = "N/A"
PRICE_RE = r"^(-?[0-9][0-9,]*(?:\.[0-9]+)?)\s*(?:/\s*(\S.*))?$"
NUMBER_RE = r"^-?[0-9][0-9,]*(?:\.[0-9]+)?$"
DATE_RE = r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$"
RETAIL_TO_WHOLESALE_MAX_RATIO = float(os.environ.get("KAMIS_DQ_MAX_RETAIL_RATIO", "3.0"))

BATCH_FACT = "warehouse._batch_fact"
BATCH_QUARANTINE = "warehouse._batch_quarantine"


# --------------------------------------------------------------------------- cleaning


def norm_text(c: Column) -> Column:
    """Collapse runs of whitespace (including non-breaking spaces) and trim."""
    return F.trim(F.regexp_replace(c, "[\\s\\u00A0]+", " "))


def null_if_blank(c: Column) -> Column:
    t = norm_text(c)
    return F.when((t == "") | (t == "-"), F.lit(None)).otherwise(t)


def _price(raw: str):
    t = null_if_blank(F.col(raw))
    ok = t.rlike(PRICE_RE)
    price = F.when(ok, F.regexp_replace(F.regexp_extract(t, PRICE_RE, 1), ",", "").cast("decimal(14,2)"))
    unit_text = F.regexp_extract(t, PRICE_RE, 2)
    unit = F.when(ok & (unit_text != ""), norm_text(unit_text))
    issue = F.when(t.isNotNull() & ~ok, F.lit(f"unparseable_{raw}"))
    return price, unit, issue


def clean(df: DataFrame) -> DataFrame:
    """Parse and standardise raw staging rows. Adds `parse_issues` and `key_valid`."""
    wp, wu, wi = _price("wholesale")
    rp, ru, ri = _price("retail")
    sv = null_if_blank(F.col("supply_volume"))
    sv_ok = sv.rlike(NUMBER_RE)
    d = norm_text(F.col("date"))
    price_date = F.when(d.rlike(DATE_RE), F.to_date(d, "yyyy-MM-dd"))
    out = df.select(
        F.col("product_id").cast("int").alias("product_id"),
        null_if_blank(F.col("commodity")).alias("product_name"),
        F.coalesce(null_if_blank(F.col("classification")), F.lit(NOT_APPLICABLE)).alias("classification"),
        F.coalesce(null_if_blank(F.col("grade")), F.lit(NOT_APPLICABLE)).alias("grade"),
        F.coalesce(null_if_blank(F.col("sex")), F.lit(NOT_APPLICABLE)).alias("sex"),
        null_if_blank(F.col("market")).alias("market"),
        null_if_blank(F.col("county")).alias("county"),
        price_date.alias("price_date"),
        F.col("date").alias("raw_date"),
        wp.alias("wholesale_price"),
        wu.alias("wholesale_unit"),
        rp.alias("retail_price"),
        ru.alias("retail_unit"),
        F.when(sv_ok, F.regexp_replace(sv, ",", "").cast("decimal(18,2)")).alias("supply_volume"),
        F.array_compact(
            F.array(wi, ri, F.when(sv.isNotNull() & ~sv_ok, F.lit("unparseable_supply_volume")))
        ).alias("parse_issues"),
        "run_id",
        F.col("source_page").cast("int").alias("source_page"),
        F.col("source_row").cast("int").alias("source_row"),
        F.col("loaded_at").alias("loaded_at"),
    )
    key_valid = F.lit(True)
    for c in KEY_COLS:
        key_valid = key_valid & F.col(c).isNotNull()
    return out.withColumn("key_valid", key_valid)


def latest_run_only(df: DataFrame) -> DataFrame:
    """Keep, for each business key, only the rows from the most recent run that staged it."""
    run_ts = F.min("loaded_at").over(Window.partitionBy("run_id"))
    ranked = df.withColumn("run_ts", run_ts).withColumn(
        "run_rank", F.dense_rank().over(Window.partitionBy(*KEY_COLS).orderBy(F.col("run_ts").desc()))
    )
    return ranked.where("run_rank = 1").drop("run_rank", "run_ts")


def collapse_exact_duplicates(df: DataFrame, extra_group_cols: list[str] | None = None) -> DataFrame:
    """One row per distinct (key, values, run); counts how many source rows it stood for."""
    group = KEY_COLS + VALUE_COLS + ["run_id"] + (extra_group_cols or [])
    first = F.min(F.struct("source_page", "source_row"))
    return df.groupBy(*group).agg(
        F.first("product_name", ignorenulls=True).alias("product_name"),
        F.count(F.lit(1)).cast("int").alias("duplicate_count"),
        first.getField("source_page").alias("source_page"),
        first.getField("source_row").alias("source_row"),
        F.max("loaded_at").alias("source_loaded_at"),
        F.array_distinct(F.flatten(F.collect_list("parse_issues"))).alias("parse_issues"),
    )


def add_dq_flags(df: DataFrame) -> DataFrame:
    w, r = F.col("wholesale_price"), F.col("retail_price")
    wu, ru = F.lower(F.col("wholesale_unit")), F.lower(F.col("retail_unit"))

    def fractional(p: Column) -> Column:
        return p.isNotNull() & ((p * 100) % 25 != 0)

    checks = [
        (w.isNull() & r.isNull(), "no_price"),
        ((w <= 0) | (r <= 0), "non_positive_price"),
        (F.col("supply_volume") < 0, "negative_supply_volume"),
        (w > r, "wholesale_gt_retail"),
        ((w > 0) & (r > w * RETAIL_TO_WHOLESALE_MAX_RATIO), "retail_gt_ratio_x_wholesale"),
        ((wu.isNotNull() & (wu != "kg")) | (ru.isNotNull() & (ru != "kg")), "unit_not_kg"),
        (wu.isNotNull() & ru.isNotNull() & (wu != ru), "unit_mismatch"),
        (fractional(w) | fractional(r), "fractional_price"),
    ]
    flags = F.concat(F.col("parse_issues"), F.array(*[F.when(cond, F.lit(name)) for cond, name in checks]))
    flag_text = F.array_join(F.array_compact(flags), ",")
    price_unit = F.when(
        F.col("wholesale_unit").isNull() | F.col("retail_unit").isNull() | (wu == ru),
        F.coalesce(F.col("wholesale_unit"), F.col("retail_unit")),
    )
    return df.withColumn("dq_flag", F.when(flag_text != "", flag_text)).withColumn("price_unit", price_unit)


def build_batches(staged: DataFrame, boundaries: DataFrame | None = None) -> dict:
    """Split cleaned staging rows into fact rows and quarantine rows, plus counts for the audit.

    `boundaries` (run_id, product_id, boundary_date): for runs that stopped before the last page,
    the oldest date on their last page. Rows of that date may continue on the unfetched next page
    (e.g. one of two conflicting variants), so they are not used; earlier runs' versions stay.
    """
    cleaned = clean(staged).cache()
    valid = cleaned.where("key_valid")
    if boundaries is not None:
        b = boundaries.select("run_id", F.col("product_id").cast("int").alias("product_id"), "boundary_date")
        valid = valid.join(
            b, (valid.run_id == b.run_id) & (valid.product_id == b.product_id)
            & (F.trim(valid.raw_date) == F.trim(b.boundary_date)), "left_anti",
        )
    invalid = cleaned.where("NOT key_valid")

    candidates = latest_run_only(valid)
    distinct = collapse_exact_duplicates(candidates).cache()
    n_per_key = F.count(F.lit(1)).over(Window.partitionBy(*KEY_COLS))
    distinct = add_dq_flags(distinct.withColumn("variants", n_per_key))

    fact = distinct.where("variants = 1").drop("variants", "parse_issues")
    conflicts = distinct.where("variants > 1").withColumn("reason", F.lit("conflicting_values"))
    invalid_rows = add_dq_flags(
        collapse_exact_duplicates(invalid, ["raw_date"]).withColumn("reason", F.lit("invalid_key"))
    )
    quarantine_cols = KEY_COLS + ["product_name", "raw_date"] + VALUE_COLS + [
        "reason", "dq_flag", "duplicate_count", "run_id", "source_page", "source_row", "source_loaded_at"
    ]
    quarantine = conflicts.withColumn("raw_date", F.date_format("price_date", "yyyy-MM-dd")).select(
        *quarantine_cols
    ).unionByName(invalid_rows.select(*quarantine_cols))

    counts = {
        "staging_rows": cleaned.count(),
        "candidate_rows": candidates.count(),
        "distinct_rows": distinct.count(),
        "business_keys": distinct.select(*KEY_COLS).distinct().count(),
        "conflict_keys": conflicts.select(*KEY_COLS).distinct().count(),
        "invalid_key_rows": invalid.count(),
    }
    return {"fact": fact, "quarantine": quarantine, "counts": counts}


# --------------------------------------------------------------------------- load

APPLY_SQL = {
    "dims": """
        INSERT INTO warehouse.dim_product (product_id, product_name)
        SELECT product_id, max(product_name) FROM (
            SELECT product_id, product_name FROM warehouse._batch_fact
            UNION ALL SELECT product_id, product_name FROM warehouse._batch_quarantine
        ) p WHERE product_name IS NOT NULL GROUP BY product_id
        ON CONFLICT (product_id) DO UPDATE SET product_name = EXCLUDED.product_name;

        INSERT INTO warehouse.dim_classification (classification, grade, sex)
        SELECT DISTINCT classification, grade, sex FROM warehouse._batch_fact
        UNION SELECT DISTINCT classification, grade, sex FROM warehouse._batch_quarantine
            WHERE reason = 'conflicting_values'
        ON CONFLICT DO NOTHING;

        INSERT INTO warehouse.dim_market (market, county)
        SELECT DISTINCT market, county FROM warehouse._batch_fact
        UNION SELECT DISTINCT market, county FROM warehouse._batch_quarantine
            WHERE reason = 'conflicting_values'
        ON CONFLICT DO NOTHING;

        INSERT INTO warehouse.dim_date
        SELECT to_char(d, 'YYYYMMDD')::int, d, extract(year FROM d), extract(quarter FROM d),
               extract(month FROM d), trim(to_char(d, 'Month')), extract(day FROM d),
               extract(isodow FROM d), extract(week FROM d)
        FROM (SELECT DISTINCT price_date AS d FROM warehouse._batch_fact) x
        ON CONFLICT DO NOTHING;
    """,
    # A newer run has conflicting values for a key: the older fact row is no longer current.
    "drop_superseded_facts": """
        DELETE FROM warehouse.fact_market_price f
        USING (
            SELECT q.product_id, c.classification_id, m.market_id,
                   to_char(q.price_date, 'YYYYMMDD')::int AS date_key, max(q.source_loaded_at) AS loaded_at
            FROM warehouse._batch_quarantine q
            JOIN warehouse.dim_classification c USING (classification, grade, sex)
            JOIN warehouse.dim_market m USING (market, county)
            WHERE q.reason = 'conflicting_values'
            GROUP BY 1, 2, 3, 4
        ) k
        WHERE f.product_id = k.product_id AND f.classification_id = k.classification_id
          AND f.market_id = k.market_id AND f.date_key = k.date_key AND f.source_loaded_at < k.loaded_at
    """,
    "upsert_facts": """
        INSERT INTO warehouse.fact_market_price (
            product_id, classification_id, market_id, date_key, wholesale_price, wholesale_unit,
            retail_price, retail_unit, price_unit, supply_volume, dq_flag, duplicate_count,
            run_id, source_page, source_row, source_loaded_at)
        SELECT b.product_id, c.classification_id, m.market_id, to_char(b.price_date, 'YYYYMMDD')::int,
               b.wholesale_price, b.wholesale_unit, b.retail_price, b.retail_unit, b.price_unit,
               b.supply_volume, b.dq_flag, b.duplicate_count, b.run_id, b.source_page, b.source_row,
               b.source_loaded_at
        FROM warehouse._batch_fact b
        JOIN warehouse.dim_classification c USING (classification, grade, sex)
        JOIN warehouse.dim_market m USING (market, county)
        WHERE NOT EXISTS (
            SELECT 1 FROM warehouse.quarantine_market_price q
            WHERE q.reason = 'conflicting_values' AND q.source_loaded_at > b.source_loaded_at
              AND q.product_id = b.product_id AND q.classification = b.classification
              AND q.grade = b.grade AND q.sex = b.sex AND q.market = b.market
              AND q.county = b.county AND q.price_date = b.price_date)
        ON CONFLICT (product_id, classification_id, market_id, date_key) DO UPDATE SET
            wholesale_price = EXCLUDED.wholesale_price, wholesale_unit = EXCLUDED.wholesale_unit,
            retail_price = EXCLUDED.retail_price, retail_unit = EXCLUDED.retail_unit,
            price_unit = EXCLUDED.price_unit, supply_volume = EXCLUDED.supply_volume,
            dq_flag = EXCLUDED.dq_flag, duplicate_count = EXCLUDED.duplicate_count,
            run_id = EXCLUDED.run_id, source_page = EXCLUDED.source_page,
            source_row = EXCLUDED.source_row, source_loaded_at = EXCLUDED.source_loaded_at,
            updated_at = now()
        WHERE warehouse.fact_market_price.source_loaded_at <= EXCLUDED.source_loaded_at
    """,
    "refresh_quarantine": """
        DELETE FROM warehouse.quarantine_market_price q
        USING (SELECT DISTINCT run_id FROM warehouse._batch_quarantine
               UNION SELECT DISTINCT run_id FROM warehouse._batch_fact) r
        WHERE q.run_id = r.run_id;

        -- keys whose latest version is now clean, or conflicting again in a newer run
        DELETE FROM warehouse.quarantine_market_price q
        USING (
            SELECT product_id, classification, grade, sex, market, county, price_date, source_loaded_at
            FROM warehouse._batch_fact
            UNION ALL
            SELECT product_id, classification, grade, sex, market, county, price_date, source_loaded_at
            FROM warehouse._batch_quarantine WHERE reason = 'conflicting_values'
        ) b
        WHERE q.reason = 'conflicting_values' AND q.source_loaded_at < b.source_loaded_at
          AND q.product_id = b.product_id AND q.classification = b.classification
          AND q.grade = b.grade AND q.sex = b.sex AND q.market = b.market
          AND q.county = b.county AND q.price_date = b.price_date;

        INSERT INTO warehouse.quarantine_market_price (
            product_id, product_name, classification, grade, sex, market, county, price_date, raw_date,
            wholesale_price, wholesale_unit, retail_price, retail_unit, supply_volume, reason, dq_flag,
            duplicate_count, run_id, source_page, source_row, source_loaded_at)
        SELECT product_id, product_name, classification, grade, sex, market, county, price_date, raw_date,
            wholesale_price, wholesale_unit, retail_price, retail_unit, supply_volume, reason, dq_flag,
            duplicate_count, run_id, source_page, source_row, source_loaded_at
        FROM warehouse._batch_quarantine b
        -- rerun of an older run: skip keys that a newer run already loaded (clean or conflicting)
        WHERE NOT EXISTS (
            SELECT 1 FROM warehouse.quarantine_market_price q
            WHERE q.reason = 'conflicting_values' AND q.source_loaded_at > b.source_loaded_at
              AND q.product_id = b.product_id AND q.classification = b.classification
              AND q.grade = b.grade AND q.sex = b.sex AND q.market = b.market
              AND q.county = b.county AND q.price_date = b.price_date)
          AND NOT EXISTS (
            SELECT 1 FROM warehouse.fact_market_price f
            JOIN warehouse.dim_classification c ON c.classification_id = f.classification_id
            JOIN warehouse.dim_market m ON m.market_id = f.market_id
            WHERE f.source_loaded_at > b.source_loaded_at AND f.product_id = b.product_id
              AND c.classification = b.classification AND c.grade = b.grade AND c.sex = b.sex
              AND m.market = b.market AND m.county = b.county
              AND f.date_key = to_char(b.price_date, 'YYYYMMDD')::int)
    """,
}


def pg_settings() -> dict:
    return {
        "host": os.environ.get("KAMIS_PG_HOST", "localhost"),
        "port": int(os.environ.get("KAMIS_PG_PORT", "5432")),
        "dbname": os.environ.get("KAMIS_PG_DB", "kamis"),
        "user": os.environ.get("KAMIS_PG_USER", "kamis"),
        "password": os.environ.get("KAMIS_PG_PASSWORD", ""),
    }


def jdbc_options(pg: dict) -> dict:
    return {
        "url": f"jdbc:postgresql://{pg['host']}:{pg['port']}/{pg['dbname']}",
        "user": pg["user"],
        "password": pg["password"],
        "driver": "org.postgresql.Driver",
    }


def read_staging(spark: SparkSession, opts: dict, run_id: str | None) -> DataFrame:
    query = "SELECT * FROM staging.kamis_market_prices"
    if run_id is not None:
        query += " WHERE run_id = '" + run_id.replace("'", "''") + "'"
    return spark.read.format("jdbc").options(**opts).option("query", query).option("fetchsize", 10000).load()


def read_boundaries(spark: SparkSession, opts: dict, run_id: str | None) -> DataFrame:
    query = """
        SELECT a.run_id, a.product_id, a.min_date AS boundary_date
        FROM staging.load_audit a JOIN staging.run_product p USING (run_id, product_id)
        WHERE NOT p.all_pages AND a.min_date IS NOT NULL
          AND a.source_page = (SELECT max(x.source_page) FROM staging.load_audit x
                               WHERE x.run_id = a.run_id AND x.product_id = a.product_id)
    """
    if run_id is not None:
        query += " AND a.run_id = '" + run_id.replace("'", "''") + "'"
    return spark.read.format("jdbc").options(**opts).option("query", query).load()


def apply_batches(pg: dict, audit_run_id: str, scope: str, counts: dict) -> dict:
    import psycopg2

    conn = psycopg2.connect(**pg)
    try:
        with conn, conn.cursor() as cur:
            cur.execute("SELECT pg_advisory_xact_lock(hashtext('kamis_warehouse_load'))")
            if scope == "rebuild":
                cur.execute("TRUNCATE warehouse.fact_market_price, warehouse.quarantine_market_price")
            cur.execute(APPLY_SQL["dims"])
            cur.execute(APPLY_SQL["drop_superseded_facts"])
            cur.execute(APPLY_SQL["upsert_facts"])
            applied = cur.rowcount
            cur.execute(APPLY_SQL["refresh_quarantine"])
            cur.execute("SELECT count(*) FROM warehouse._batch_fact")
            fact_rows = cur.fetchone()[0]
            cur.execute("SELECT count(*) FROM warehouse._batch_quarantine")
            quarantine_rows = cur.fetchone()[0]
            cur.execute(
                "SELECT (SELECT count(*) FROM warehouse._batch_fact WHERE dq_flag IS NOT NULL)"
                " + (SELECT count(*) FROM warehouse._batch_quarantine WHERE dq_flag IS NOT NULL)"
            )
            flagged = cur.fetchone()[0]
            audit = dict(counts, fact_rows=fact_rows, fact_rows_applied=applied,
                         quarantine_rows=quarantine_rows, flagged_rows=flagged)
            cur.execute(
                """
                INSERT INTO warehouse.transform_audit (run_id, scope, staging_rows, candidate_rows,
                    distinct_rows, business_keys, fact_rows, fact_rows_applied, conflict_keys,
                    invalid_key_rows, quarantine_rows, flagged_rows)
                VALUES (%(run_id)s, %(scope)s, %(staging_rows)s, %(candidate_rows)s, %(distinct_rows)s,
                    %(business_keys)s, %(fact_rows)s, %(fact_rows_applied)s, %(conflict_keys)s,
                    %(invalid_key_rows)s, %(quarantine_rows)s, %(flagged_rows)s)
                ON CONFLICT (run_id) DO UPDATE SET scope = EXCLUDED.scope,
                    staging_rows = EXCLUDED.staging_rows, candidate_rows = EXCLUDED.candidate_rows,
                    distinct_rows = EXCLUDED.distinct_rows, business_keys = EXCLUDED.business_keys,
                    fact_rows = EXCLUDED.fact_rows, fact_rows_applied = EXCLUDED.fact_rows_applied,
                    conflict_keys = EXCLUDED.conflict_keys, invalid_key_rows = EXCLUDED.invalid_key_rows,
                    quarantine_rows = EXCLUDED.quarantine_rows, flagged_rows = EXCLUDED.flagged_rows,
                    finished_at = now()
                """,
                dict(audit, run_id=audit_run_id, scope=scope),
            )
            cur.execute(f"DROP TABLE IF EXISTS {BATCH_FACT}, {BATCH_QUARANTINE}")
        return audit
    finally:
        conn.close()


def build_spark(app_name: str = "kamis_transform") -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", os.environ.get("KAMIS_SPARK_SHUFFLE_PARTITIONS", "8"))
    )
    if os.environ.get("SPARK_MASTER"):
        builder = builder.master(os.environ["SPARK_MASTER"])
    if os.environ.get("KAMIS_JDBC_JAR"):
        builder = builder.config("spark.jars", os.environ["KAMIS_JDBC_JAR"])
    return builder.getOrCreate()


def run(run_id: str | None, rebuild: bool) -> dict:
    import psycopg2

    pg = pg_settings()
    opts = jdbc_options(pg)
    # One transform at a time (read -> apply), so a rebuild can't apply a stale snapshot or
    # share batch tables with a scheduled run. Held on its own session for the whole run.
    lock_conn = psycopg2.connect(**pg)
    lock_conn.autocommit = True
    lock_conn.cursor().execute("SELECT pg_advisory_lock(hashtext('kamis_transform_run'))")
    spark = build_spark()
    try:
        staged = read_staging(spark, opts, None if rebuild else run_id)
        batches = build_batches(staged, read_boundaries(spark, opts, None if rebuild else run_id))
        write = {"mode": "overwrite"}
        batches["fact"].write.format("jdbc").options(**opts).option("dbtable", BATCH_FACT).save(**write)
        batches["quarantine"].write.format("jdbc").options(**opts).option("dbtable", BATCH_QUARANTINE).save(**write)
        audit_run_id = run_id or "rebuild_" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        audit = apply_batches(pg, audit_run_id, "rebuild" if rebuild else "run", batches["counts"])
        log.info("transform finished for %s: %s", audit_run_id, audit)
        print(f"KAMIS_TRANSFORM_AUDIT {audit_run_id} {audit}")
        return audit
    finally:
        spark.stop()
        lock_conn.close()


def main(argv=None) -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--run-id", help="transform the rows staged by this run")
    parser.add_argument("--rebuild", action="store_true", help="truncate facts/quarantine and recompute from all staging")
    args = parser.parse_args(argv)
    if not args.run_id and not args.rebuild:
        parser.error("--run-id or --rebuild is required")
    run(args.run_id, args.rebuild)


if __name__ == "__main__":
    main()
