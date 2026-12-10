"""Decide which (product, page) slices a run must extract."""

from __future__ import annotations

import logging

from kamis_pipeline.config import Config, raw_page_path
from kamis_pipeline.extract import Product, Source, iter_pages_until_short
from kamis_pipeline.load_staging import last_loaded_date, record_run_product

log = logging.getLogger(__name__)

MODES = ("backfill", "incremental")


def plan_product_pages(conn, source: Source, cfg: Config, product: Product, mode: str, run_id: str) -> list[dict]:
    """Return the slices to extract for one product and record the plan in staging.run_product.

    backfill: every page (count read from the pager, or found by fetching until a short page).
    incremental: page 1, then the next page while the fetched page has no row older than the
    last date already loaded, so a busy period can't leave a gap. With no earlier data, every page.
    Pages downloaded while probing are cached in raw storage and reused by the extract task.
    """
    if mode not in MODES:
        raise ValueError(f"mode must be one of {MODES}, got {mode!r}")
    pid = product.product_id
    page_count = source.get_page_count(pid)
    last = None

    def dest(page: int):
        return raw_page_path(cfg, run_id, pid, page)

    if mode == "backfill" and page_count is not None:
        pages = list(range(1, page_count))
        # The pager may only show a window of page links, so confirm the last linked page is
        # short; if it is full, keep fetching until a short page appears.
        reached_end = False
        for page, _path, export in iter_pages_until_short(source, pid, cfg.per_page, dest, start=page_count):
            pages.append(page)
            reached_end = len(export.rows) < cfg.per_page
            if page >= page_count and not source.is_complete(pid):
                break
    else:
        if mode == "incremental":
            last = last_loaded_date(conn, pid, run_id)

        def has_older_row(export) -> bool:
            return last is not None and export.min_date is not None and export.min_date < last

        pages, reached_end = [], False
        for page, _path, export in iter_pages_until_short(
            source, pid, cfg.per_page, dest, stop_when=has_older_row if last else None
        ):
            pages.append(page)
            if len(export.rows) < cfg.per_page:
                reached_end = True
            # a partial source (fixtures) has no pages beyond the count; the live pager is only a
            # hint, so keep fetching until a short page or an already-loaded date
            if page_count is not None and page >= page_count and not source.is_complete(pid):
                break
            if has_older_row(export):
                break

    all_pages = reached_end and source.is_complete(pid)
    planned = record_run_product(conn, run_id, pid, product.name, mode, len(pages), all_pages, last)
    pages = list(range(1, max(planned, len(pages)) + 1))
    log.info("product %s (%s): mode=%s pages=%s all_pages=%s last_loaded=%s", pid, product.name, mode, pages, all_pages, last)
    return [{"product_id": pid, "product_name": product.name, "page": p} for p in pages]
