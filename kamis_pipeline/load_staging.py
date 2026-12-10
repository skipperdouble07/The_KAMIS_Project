"""Idempotent loader for staging.kamis_market_prices. Raw copy: rows are inserted unchanged."""

from __future__ import annotations

from kamis_pipeline import STAGING_COLUMNS
from kamis_pipeline.extract import ExportFile

_INSERT_COLUMNS = STAGING_COLUMNS + ("product_id", "source_page", "source_row", "source_file", "run_id", "loaded_at")


def _quoted(cols) -> str:
    return ", ".join(f'"{c}"' for c in cols)


def load_page(conn, export: ExportFile, product_id: int, page: int, run_id: str, source_file: str) -> int:
    """Replace the (product_id, page, run_id) slice with the rows of `export`. Returns rows inserted.

    The delete and insert run in one transaction, so a retried task never double-loads.
    Duplicate rows from the source are kept; source_row tells them apart.
    Every row of a run gets the time the run first loaded data as loaded_at, so retrying or
    clearing an old run never makes its data look newer than a later run's.
    """
    from psycopg2.extras import execute_values

    with conn, conn.cursor() as cur:
        cur.execute(
            "SELECT coalesce(min(loaded_at), now()) FROM staging.kamis_market_prices WHERE run_id = %s",
            (run_id,),
        )
        run_loaded_at = cur.fetchone()[0]
        rows = [
            tuple(values) + (product_id, page, n, source_file, run_id, run_loaded_at)
            for n, values in enumerate(export.rows, start=1)
        ]
        cur.execute(
            "DELETE FROM staging.kamis_market_prices WHERE product_id = %s AND source_page = %s AND run_id = %s",
            (product_id, page, run_id),
        )
        if rows:
            execute_values(
                cur,
                f"INSERT INTO staging.kamis_market_prices ({_quoted(_INSERT_COLUMNS)}) VALUES %s",
                rows,
                page_size=1000,
            )
        cur.execute(
            "SELECT count(*) FROM staging.kamis_market_prices WHERE product_id = %s AND source_page = %s AND run_id = %s",
            (product_id, page, run_id),
        )
        inserted = cur.fetchone()[0]
        if inserted != len(rows):
            raise RuntimeError(f"staging reconciliation failed: read {len(rows)} rows, table has {inserted}")
        dates = [r[9] for r in export.rows]
        cur.execute(
            """
            INSERT INTO staging.load_audit (run_id, product_id, source_page, source_file, file_sha256,
                rows_read, rows_inserted, first_date, last_date, min_date, max_date, is_descending)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (run_id, product_id, source_page) DO UPDATE SET
                source_file = EXCLUDED.source_file, file_sha256 = EXCLUDED.file_sha256,
                rows_read = EXCLUDED.rows_read, rows_inserted = EXCLUDED.rows_inserted,
                first_date = EXCLUDED.first_date, last_date = EXCLUDED.last_date,
                min_date = EXCLUDED.min_date, max_date = EXCLUDED.max_date,
                is_descending = EXCLUDED.is_descending, loaded_at = now()
            """,
            (
                run_id, product_id, page, source_file, export.sha256, len(rows), inserted,
                dates[0] if dates else None, dates[-1] if dates else None,
                export.min_date, export.max_date, export.is_descending,
            ),
        )
    return inserted


def record_run_product(conn, run_id: str, product_id: int, product_name: str, mode: str,
                       pages_planned: int, all_pages: bool, last_loaded_date: str | None) -> None:
    with conn, conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO staging.run_product (run_id, product_id, product_name, mode, pages_planned,
                all_pages, last_loaded_date)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (run_id, product_id) DO UPDATE SET
                product_name = EXCLUDED.product_name, mode = EXCLUDED.mode,
                pages_planned = EXCLUDED.pages_planned, all_pages = EXCLUDED.all_pages,
                last_loaded_date = EXCLUDED.last_loaded_date, recorded_at = now()
            """,
            (run_id, product_id, product_name, mode, pages_planned, all_pages, last_loaded_date),
        )


def last_loaded_date(conn, product_id: int, exclude_run_id: str) -> str | None:
    """Latest well-formed date already staged for a product by earlier runs."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT max(max_date) FROM staging.load_audit
            WHERE product_id = %s AND run_id <> %s AND max_date IS NOT NULL
            """,
            (product_id, exclude_run_id),
        )
        return cur.fetchone()[0]
