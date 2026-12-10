"""Data-quality checks run after each pipeline run."""

from __future__ import annotations

import logging
from dataclasses import dataclass

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class CheckResult:
    name: str
    ok: bool
    detail: str
    severity: str = "error"  # error fails the run; warning and info are logged only


class DataQualityError(RuntimeError):
    pass


def _rows(cur, sql: str, params: tuple) -> list[tuple]:
    cur.execute(sql, params)
    return cur.fetchall()


def run_checks(conn, run_id: str, per_page: int) -> list[CheckResult]:
    results: list[CheckResult] = []
    add = results.append
    with conn.cursor() as cur:
        products = _rows(
            cur,
            "SELECT product_id, mode, pages_planned, all_pages FROM staging.run_product WHERE run_id = %s ORDER BY 1",
            (run_id,),
        )
        add(CheckResult("run_has_products", bool(products), f"{len(products)} products planned"))

        missing = _rows(
            cur,
            """
            SELECT p.product_id, p.pages_planned, count(a.source_page)
            FROM staging.run_product p
            LEFT JOIN staging.load_audit a USING (run_id, product_id)
            WHERE p.run_id = %s GROUP BY 1, 2 HAVING count(a.source_page) <> p.pages_planned
            """,
            (run_id,),
        )
        add(CheckResult("all_planned_pages_loaded", not missing, f"products with missing pages: {missing}"))

        mismatched = _rows(
            cur,
            """
            SELECT a.product_id, a.source_page, a.rows_read, a.rows_inserted, count(s.*)
            FROM staging.load_audit a
            LEFT JOIN staging.kamis_market_prices s
              ON s.run_id = a.run_id AND s.product_id = a.product_id AND s.source_page = a.source_page
            WHERE a.run_id = %s
            GROUP BY 1, 2, 3, 4
            HAVING a.rows_read <> a.rows_inserted OR a.rows_inserted <> count(s.*)
            """,
            (run_id,),
        )
        add(CheckResult("export_vs_staging_row_counts", not mismatched, f"mismatched pages: {mismatched}"))

        audit = _rows(
            cur,
            """
            SELECT a.product_id, a.source_page, a.rows_read, a.first_date, a.last_date, a.is_descending,
                   p.pages_planned, p.all_pages
            FROM staging.load_audit a JOIN staging.run_product p USING (run_id, product_id)
            WHERE a.run_id = %s ORDER BY 1, 2
            """,
            (run_id,),
        )
    by_product: dict[int, list[tuple]] = {}
    for row in audit:
        by_product.setdefault(row[0], []).append(row)

    # an empty page is only expected after a full final page (row count a multiple of per_page)
    last_page = {r[0]: r[1] for r in audit}
    empty = [(r[0], r[1]) for r in audit if r[2] == 0 and not (r[1] > 1 and r[1] == last_page[r[0]])]
    add(CheckResult("no_empty_pages", not empty, f"empty pages: {empty}"))
    not_desc = [(r[0], r[1]) for r in audit if r[5] is False]
    add(CheckResult("dates_descending_within_page", not not_desc, f"pages not sorted newest first: {not_desc}"))

    gaps, short_middle, last_full, partial = [], [], [], []
    for pid, pages in by_product.items():
        for a, b in zip(pages, pages[1:]):
            if b[1] != a[1] + 1:
                gaps.append((pid, a[1], b[1]))
            elif a[4] and b[3] and a[4] < b[3]:
                gaps.append((pid, a[1], b[1], a[4], b[3]))
        for r in pages[:-1]:
            if r[2] != per_page:
                short_middle.append((pid, r[1], r[2]))
        last = pages[-1]
        if last[7]:
            if last[2] >= per_page:
                last_full.append((pid, last[1], last[2]))
        else:
            partial.append(pid)
    add(CheckResult("pages_contiguous_and_descending", not gaps, f"page breaks out of order: {gaps}"))
    add(CheckResult("only_last_page_short", not short_middle, f"non-final pages with != {per_page} rows: {short_middle}"))
    add(CheckResult("last_page_short", not last_full, f"final pages with {per_page} rows (more data may exist): {last_full}"))
    add(CheckResult(
        "products_fully_fetched", True,
        f"products where not every page was fetched (incremental, or partial source): {partial}", "info",
    ))

    with conn.cursor() as cur:
        t = _rows(
            cur,
            """
            SELECT staging_rows, candidate_rows, distinct_rows, business_keys, fact_rows,
                   fact_rows_applied, conflict_keys, invalid_key_rows, quarantine_rows, flagged_rows
            FROM warehouse.transform_audit WHERE run_id = %s
            """,
            (run_id,),
        )
        if not t:
            add(CheckResult("transform_ran", False, "no warehouse.transform_audit row for this run"))
        else:
            (staging_rows, candidates, distinct, keys, fact_rows, applied,
             conflict_keys, invalid_rows, quarantine_rows, flagged) = t[0]
            staged = _rows(cur, "SELECT count(*) FROM staging.kamis_market_prices WHERE run_id = %s", (run_id,))[0][0]
            add(CheckResult("transform_read_all_staged_rows", staging_rows == staged,
                            f"staging has {staged} rows for the run, transform read {staging_rows}"))
            add(CheckResult("keys_accounted_for", keys == fact_rows + conflict_keys,
                            f"business keys {keys} = fact {fact_rows} + conflicting {conflict_keys}"))
            in_fact = _rows(cur, "SELECT count(*) FROM warehouse.fact_market_price WHERE run_id = %s", (run_id,))[0][0]
            # A later run (by staging load time) may already own some of this run's keys.
            newer = _rows(
                cur,
                """
                SELECT count(DISTINCT run_id) FROM staging.kamis_market_prices
                WHERE loaded_at > (SELECT min(loaded_at) FROM staging.kamis_market_prices WHERE run_id = %s)
                """,
                (run_id,),
            )[0][0]
            ok = in_fact == fact_rows if newer == 0 else in_fact <= fact_rows
            add(CheckResult("warehouse_rows_match_transform", ok,
                            f"fact rows from this run {in_fact}, clean keys {fact_rows}, rows applied {applied}"))
            in_q = _rows(cur, "SELECT count(*) FROM warehouse.quarantine_market_price WHERE run_id = %s", (run_id,))[0][0]
            add(CheckResult("quarantine_rows_match_transform",
                            in_q == quarantine_rows if newer == 0 else in_q <= quarantine_rows,
                            f"quarantine rows from this run {in_q}, expected {quarantine_rows}"))
            add(CheckResult("dedup_summary", True,
                            f"staged {staging_rows}, latest-run rows {candidates}, distinct {distinct}, "
                            f"exact duplicates collapsed {candidates - distinct}, conflicting keys {conflict_keys}, "
                            f"invalid-key rows {invalid_rows}", "info"))
            flags = _rows(
                cur,
                """
                SELECT flag, count(*) FROM warehouse.fact_market_price,
                     unnest(string_to_array(dq_flag, ',')) AS flag
                WHERE run_id = %s GROUP BY 1 ORDER BY 2 DESC
                """,
                (run_id,),
            )
            add(CheckResult("dq_flags", True, f"{flagged} flagged rows; by flag: {dict(flags)}", "info"))
    return results


def assert_quality(conn, run_id: str, per_page: int) -> list[CheckResult]:
    results = run_checks(conn, run_id, per_page)
    for r in results:
        level = logging.INFO if r.ok else (logging.ERROR if r.severity == "error" else logging.WARNING)
        log.log(level, "[%s] %s: %s", "PASS" if r.ok else "FAIL", r.name, r.detail)
    failed = [r for r in results if not r.ok and r.severity == "error"]
    if failed:
        raise DataQualityError("; ".join(f"{r.name}: {r.detail}" for r in failed))
    return results
