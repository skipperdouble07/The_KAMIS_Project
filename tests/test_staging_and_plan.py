"""Integration tests against PostgreSQL (set KAMIS_TEST_PG_DSN)."""

from kamis_pipeline.config import Config
from kamis_pipeline.extract import FixtureSource, Product, read_export
from kamis_pipeline.load_staging import last_loaded_date, load_page, record_run_product
from kamis_pipeline.plan import plan_product_pages
from kamis_pipeline.quality import run_checks
from tests.conftest import WHEAT_PAGES


def _count(conn, sql, params=()):
    with conn, conn.cursor() as cur:
        cur.execute(sql, params)
        return cur.fetchone()[0]


def test_staging_preserves_duplicates_and_reload_is_idempotent(pg_conn, run_id):
    for page, path in enumerate(WHEAT_PAGES, start=1):
        load_page(pg_conn, read_export(path), 3, page, run_id, str(path))
    assert _count(pg_conn, "SELECT count(*) FROM staging.kamis_market_prices") == 6926
    distinct = _count(pg_conn, """SELECT count(*) FROM (SELECT DISTINCT commodity, classification, grade, sex,
        market, wholesale, retail, supply_volume, county, "date" FROM staging.kamis_market_prices) d""")
    assert distinct == 6559

    # retrying a page replaces it instead of appending
    load_page(pg_conn, read_export(WHEAT_PAGES[1]), 3, 2, run_id, "retry")
    assert _count(pg_conn, "SELECT count(*) FROM staging.kamis_market_prices") == 6926
    assert _count(pg_conn, "SELECT count(*) FROM staging.kamis_market_prices WHERE source_file = 'retry'") == 3000

    # raw values are unchanged
    with pg_conn.cursor() as cur:
        cur.execute("""SELECT retail, supply_volume FROM staging.kamis_market_prices
                       WHERE run_id = %s AND source_page = 3 AND source_row = 1""", (run_id,))
        assert cur.fetchone() == (" - ", None)

    # a later run stages the same records again; that is expected
    load_page(pg_conn, read_export(WHEAT_PAGES[0]), 3, 1, run_id + "_next", "next")
    assert _count(pg_conn, "SELECT count(*) FROM staging.kamis_market_prices") == 9926


def test_plan_backfill_and_incremental(pg_conn, run_id, tmp_path):
    cfg = Config(source="fixtures", raw_dir=tmp_path)
    src = FixtureSource(cfg)
    wheat = Product(3, "Wheat")
    slices = plan_product_pages(pg_conn, src, cfg, wheat, "backfill", run_id)
    assert [s["page"] for s in slices] == [1, 2, 3]
    for s in slices:
        load_page(pg_conn, read_export(WHEAT_PAGES[s["page"] - 1]), 3, s["page"], run_id, "f")

    # last loaded date is 2026-12-09 and page 1 has older rows -> only page 1
    inc = plan_product_pages(pg_conn, src, cfg, wheat, "incremental", run_id + "_inc")
    assert [s["page"] for s in inc] == [1]
    assert (tmp_path / "product=3").exists()


def test_plan_backfill_keeps_going_past_a_windowed_pager(pg_conn, run_id, tmp_path):
    """If the pager only links up to page 2 but page 2 is full, fetching continues to page 3."""
    cfg = Config(source="fixtures", raw_dir=tmp_path)
    src = FixtureSource(cfg)
    src.get_page_count = lambda pid: 2
    slices = plan_product_pages(pg_conn, src, cfg, Product(3, "Wheat"), "backfill", run_id)
    assert [s["page"] for s in slices] == [1, 2, 3]
    with pg_conn, pg_conn.cursor() as cur:
        cur.execute("SELECT pages_planned, all_pages FROM staging.run_product WHERE run_id = %s", (run_id,))
        assert cur.fetchone() == (3, True)


def test_reloading_an_old_run_keeps_its_load_time(pg_conn):
    page1 = read_export(WHEAT_PAGES[1])
    load_page(pg_conn, page1, 3, 1, "run_a", "a1")
    load_page(pg_conn, read_export(WHEAT_PAGES[2]), 3, 2, "run_a", "a2")
    load_page(pg_conn, page1, 3, 1, "run_b", "b1")
    load_page(pg_conn, page1, 3, 1, "run_a", "a1")  # retry / clear of the older run
    with pg_conn, pg_conn.cursor() as cur:
        cur.execute("SELECT run_id, count(DISTINCT loaded_at), min(loaded_at) FROM staging.kamis_market_prices "
                    "WHERE run_id IN ('run_a', 'run_b') GROUP BY run_id ORDER BY run_id")
        (_, n_a, ts_a), (_, n_b, ts_b) = cur.fetchall()
    assert n_a == 1 and n_b == 1 and ts_a < ts_b


def test_plan_partial_fixture_product(pg_conn, run_id, tmp_path):
    cfg = Config(source="fixtures", raw_dir=tmp_path)
    slices = plan_product_pages(pg_conn, FixtureSource(cfg), cfg, Product(4, "Rice"), "backfill", run_id)
    assert [s["page"] for s in slices] == [1]
    with pg_conn, pg_conn.cursor() as cur:
        cur.execute("SELECT all_pages FROM staging.run_product WHERE run_id = %s", (run_id,))
        assert cur.fetchone() == (False,)


def test_quality_checks_on_staging(pg_conn, run_id, tmp_path):
    cfg = Config(source="fixtures", raw_dir=tmp_path)
    plan_product_pages(pg_conn, FixtureSource(cfg), cfg, Product(3, "Wheat"), "backfill", run_id)
    for page, path in enumerate(WHEAT_PAGES, start=1):
        load_page(pg_conn, read_export(path), 3, page, run_id, str(path))
    results = {r.name: r for r in run_checks(pg_conn, run_id, 3000)}
    for name in ("all_planned_pages_loaded", "export_vs_staging_row_counts", "no_empty_pages",
                 "dates_descending_within_page", "pages_contiguous_and_descending",
                 "only_last_page_short", "last_page_short"):
        assert results[name].ok, results[name]
    assert not results["transform_ran"].ok  # transform has not run yet

    # simulate a page lost between export and staging
    with pg_conn, pg_conn.cursor() as cur:
        cur.execute("DELETE FROM staging.kamis_market_prices WHERE run_id = %s AND source_page = 2 AND source_row <= 5", (run_id,))
    results = {r.name: r for r in run_checks(pg_conn, run_id, 3000)}
    assert not results["export_vs_staging_row_counts"].ok


def test_watermark_ignores_runs_with_missing_pages(pg_conn, run_id):
    record_run_product(pg_conn, run_id, 3, "Wheat", "backfill", 3, True, None)
    load_page(pg_conn, read_export(WHEAT_PAGES[0]), 3, 1, run_id, "p1")  # pages 2-3 failed
    assert last_loaded_date(pg_conn, 3, "next") is None
    for page in (2, 3):
        load_page(pg_conn, read_export(WHEAT_PAGES[page - 1]), 3, page, run_id, f"p{page}")
    assert last_loaded_date(pg_conn, 3, "next") == "2026-12-09"


def test_replanned_run_uses_only_earlier_runs_and_drops_extra_pages(pg_conn, run_id):
    record_run_product(pg_conn, run_id, 3, "Wheat", "incremental", 2, False, None)
    for page in (1, 2):
        load_page(pg_conn, read_export(WHEAT_PAGES[page - 1]), 3, page, run_id, f"p{page}")
    record_run_product(pg_conn, run_id + "_later", 3, "Wheat", "incremental", 1, False, None)
    load_page(pg_conn, read_export(WHEAT_PAGES[0]), 3, 1, run_id + "_later", "l1")
    # clearing the earlier run: the later run must not move its watermark
    assert last_loaded_date(pg_conn, 3, run_id) is None
    record_run_product(pg_conn, run_id, 3, "Wheat", "incremental", 1, False, None)
    assert _count(pg_conn, "SELECT count(*) FROM staging.load_audit WHERE run_id = %s", (run_id,)) == 1
    assert _count(pg_conn, "SELECT count(*) FROM staging.kamis_market_prices WHERE run_id = %s", (run_id,)) == 3000
