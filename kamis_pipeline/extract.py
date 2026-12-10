"""Extraction from KAMIS: product list, page count, Excel export download and parsing.

Only "Export to Excel" is a supported extraction route (there is no API). Parts that
depend on the live site (page URL, export URL, product dropdown markup) are
configurable because they could not be verified from the build environment; see README.
"""

from __future__ import annotations

import hashlib
import io
import json
import logging
import os
import re
import time
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Iterable, Protocol
from urllib.parse import parse_qs, urljoin, urlparse

from kamis_pipeline import EXPECTED_COLUMNS
from kamis_pipeline.config import Config

log = logging.getLogger(__name__)

XLSX_MAGIC = b"PK\x03\x04"
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


class ExportValidationError(ValueError):
    """The downloaded file is not a usable KAMIS export."""


@dataclass(frozen=True)
class Product:
    product_id: int
    name: str


@dataclass(frozen=True)
class ExportFile:
    """A parsed export page. Values are raw text, exactly as exported (None for empty cells)."""

    rows: list[tuple[str | None, ...]]
    sha256: str

    @property
    def dates(self) -> list[str]:
        return [r[9].strip() for r in self.rows if r[9] and DATE_RE.match(r[9].strip())]

    @property
    def min_date(self) -> str | None:
        return min(self.dates, default=None)

    @property
    def max_date(self) -> str | None:
        return max(self.dates, default=None)

    @property
    def is_descending(self) -> bool:
        d = self.dates
        return all(a >= b for a, b in zip(d, d[1:]))


# --------------------------------------------------------------------------- parsing


def _cell_text(value) -> str | None:
    if value is None:
        return None
    if isinstance(value, str):
        return value
    if isinstance(value, bool):
        return str(value)
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        return repr(value)
    if isinstance(value, datetime):
        return value.isoformat(sep=" ")
    if isinstance(value, date):
        return value.isoformat()
    return str(value)


def read_export(source: str | os.PathLike | bytes) -> ExportFile:
    """Parse a KAMIS export (an .xlsx file, despite the .xls name) into raw text rows.

    Raises ExportValidationError when the file is not .xlsx or the header is not the
    expected 10 columns. Fully empty rows (openpyxl padding) are skipped; nothing else is
    changed: no trimming, no type conversion beyond rendering numeric cells as text.
    """
    import openpyxl

    data = source if isinstance(source, bytes) else Path(source).read_bytes()
    if not data.startswith(XLSX_MAGIC):
        raise ExportValidationError(f"not an .xlsx (zip) file; first bytes {data[:8]!r}")
    try:
        wb = openpyxl.load_workbook(io.BytesIO(data), read_only=True, data_only=True)
    except Exception as exc:  # corrupt zip, missing parts, ...
        raise ExportValidationError(f"cannot open workbook: {exc}") from exc
    try:
        ws = wb.worksheets[0]
        it = ws.iter_rows(values_only=True)
        header = next(it, None)
        header = tuple(_cell_text(v) for v in header) if header else ()
        while header and header[-1] is None:
            header = header[:-1]
        if header != EXPECTED_COLUMNS:
            raise ExportValidationError(f"unexpected header {header!r}; expected {EXPECTED_COLUMNS!r}")
        rows = []
        for n, raw in enumerate(it, start=2):
            values = tuple(_cell_text(v) for v in raw)
            if all(v is None for v in values):
                continue
            extra = values[len(EXPECTED_COLUMNS):]
            if any(v is not None for v in extra):
                raise ExportValidationError(f"row {n} has values beyond the expected 10 columns")
            values = (values + (None,) * len(EXPECTED_COLUMNS))[: len(EXPECTED_COLUMNS)]
            rows.append(values)
    finally:
        wb.close()
    return ExportFile(rows=rows, sha256=hashlib.sha256(data).hexdigest())


def parse_products(html: str) -> list[Product]:
    """Read the product ID -> name list from the Product dropdown on the market page."""
    from bs4 import BeautifulSoup

    soup = BeautifulSoup(html, "html.parser")
    candidates = [
        s
        for s in soup.find_all("select")
        if "product" in " ".join(filter(None, [s.get("name"), s.get("id")])).lower()
    ]
    products: dict[int, Product] = {}
    for select in candidates:
        for opt in select.find_all("option"):
            value = (opt.get("value") or "").strip()
            name = opt.get_text(strip=True)
            if value.isdigit() and name:
                products.setdefault(int(value), Product(int(value), name))
    return sorted(products.values(), key=lambda p: p.product_id)


def page_locator(page_url_template: str) -> tuple[re.Pattern, bool]:
    """Regex that extracts the paging number from a pager href, and whether it is a row offset.

    Derived from the page URL template: the paging placeholder may sit in the path
    (/site/market/{offset}) or in the query string (?page={page}).
    """
    parsed = urlparse(page_url_template)
    for placeholder, is_offset in (("{offset}", True), ("{page}", False)):
        if placeholder in parsed.path:
            prefix = parsed.path.split(placeholder)[0].replace("{base}", "")
            return re.compile(r"^(?:.*?)" + re.escape(prefix) + r"(\d+)/?$"), is_offset
        for name, values in parse_qs(parsed.query).items():
            if values and values[0] == placeholder:
                return re.compile(r"(?:^|&)" + re.escape(name) + r"=(\d+)(?:&|$)"), is_offset
    raise ValueError(f"page URL template has no {{page}} or {{offset}} placeholder: {page_url_template}")


def parse_page_count(html: str, page_url_template: str, per_page: int) -> int | None:
    """Highest page number linked from the pager, or None if there is no pager link."""
    from bs4 import BeautifulSoup

    pattern, is_offset = page_locator(page_url_template)
    in_path = "{" in urlparse(page_url_template).path.replace("{base}", "")
    soup = BeautifulSoup(html, "html.parser")
    best = None
    for a in soup.find_all("a", href=True):
        href = urlparse(a["href"])
        m = pattern.search(href.path if in_path else href.query)
        if not m:
            continue
        n = int(m.group(1))
        page = n // per_page + 1 if is_offset else n
        best = page if best is None else max(best, page)
    return best


def find_export_url(html: str, page_url: str) -> str | None:
    """Locate the "Export to Excel" link on a market page."""
    from bs4 import BeautifulSoup

    soup = BeautifulSoup(html, "html.parser")
    for tag in soup.find_all(["a", "form", "button"]):
        text = " ".join(
            filter(None, [tag.get_text(" ", strip=True), tag.get("value"), tag.get("title")])
        ).lower()
        target = tag.get("href") or tag.get("action") or tag.get("formaction")
        if target and "export" in text and ("excel" in text or "xls" in text):
            return urljoin(page_url, target)
    return None


# --------------------------------------------------------------------------- sources


class Source(Protocol):
    def get_products(self) -> list[Product]: ...

    def get_page_count(self, product_id: int) -> int | None: ...

    def is_complete(self, product_id: int) -> bool: ...

    def fetch_export(self, product_id: int, page: int) -> bytes: ...


class FixtureSource:
    """Offline source backed by sample export files listed in a JSON manifest."""

    def __init__(self, cfg: Config):
        self.manifest_path = cfg.fixture_manifest
        manifest = json.loads(self.manifest_path.read_text())
        self._products = {int(p["product_id"]): p for p in manifest["products"]}

    def get_products(self) -> list[Product]:
        return [Product(pid, p["name"]) for pid, p in sorted(self._products.items())]

    def get_page_count(self, product_id: int) -> int | None:
        return len(self._products[product_id]["pages"])

    def is_complete(self, product_id: int) -> bool:
        return bool(self._products[product_id].get("complete", True))

    def fetch_export(self, product_id: int, page: int) -> bytes:
        pages = self._products[product_id]["pages"]
        if not 1 <= page <= len(pages):
            raise ExportValidationError(f"fixture product {product_id} has no page {page}")
        return (self.manifest_path.parent / pages[page - 1]).resolve().read_bytes()


class HttpSource:
    """Live KAMIS site. Tries plain HTTP first, then a headless Playwright browser."""

    def __init__(self, cfg: Config):
        import requests
        from requests.adapters import HTTPAdapter
        from urllib3.util.retry import Retry

        self.cfg = cfg
        self.session = requests.Session()
        self.session.headers["User-Agent"] = cfg.user_agent
        retry = Retry(
            total=cfg.http_retries,
            backoff_factor=cfg.http_backoff,
            status_forcelist=(429, 500, 502, 503, 504),
            allowed_methods=("GET", "POST"),
            respect_retry_after_header=True,
        )
        self.session.mount("https://", HTTPAdapter(max_retries=retry))
        self.session.mount("http://", HTTPAdapter(max_retries=retry))
        self._last_request = 0.0

    def _get(self, url: str):
        wait = self.cfg.request_delay - (time.monotonic() - self._last_request)
        if wait > 0:
            time.sleep(wait)
        try:
            resp = self.session.get(url, timeout=self.cfg.http_timeout)
        finally:
            self._last_request = time.monotonic()
        resp.raise_for_status()
        return resp

    def page_url(self, product_id: int, page: int) -> str:
        return self.cfg.page_url_template.format(
            base=self.cfg.base_url,
            product_id=product_id,
            per_page=self.cfg.per_page,
            page=page,
            offset=(page - 1) * self.cfg.per_page,
        )

    def _page_param(self) -> tuple[str, bool]:
        """Name of the paging query parameter in the template and whether it is an offset."""
        query = parse_qs(urlparse(self.cfg.page_url_template).query)
        for name, values in query.items():
            if values and values[0] in ("{page}", "{offset}"):
                return name, values[0] == "{offset}"
        return "page", False

    def get_products(self) -> list[Product]:
        html = self._get(self.page_url(1, 1)).text
        products = parse_products(html)
        if not products:
            raise RuntimeError("no products found in the Product dropdown; page markup may have changed")
        return products

    def get_page_count(self, product_id: int) -> int | None:
        html = self._get(self.page_url(product_id, 1)).text
        count = parse_page_count(html, self.cfg.page_url_template, self.cfg.per_page)
        # no pager: a single page if the results table is there, otherwise unknown (probe by fetching)
        return count if count is not None else (1 if "<table" in html.lower() else None)

    def is_complete(self, product_id: int) -> bool:
        return True

    def fetch_export(self, product_id: int, page: int) -> bytes:
        page_url = self.page_url(product_id, page)
        errors = []
        if self.cfg.playwright != "always":
            try:
                if self.cfg.export_url_template:
                    url = self.cfg.export_url_template.format(
                        base=self.cfg.base_url,
                        product_id=product_id,
                        per_page=self.cfg.per_page,
                        page=page,
                        offset=(page - 1) * self.cfg.per_page,
                    )
                else:
                    url = find_export_url(self._get(page_url).text, page_url)
                    if not url:
                        raise ExportValidationError("no 'Export to Excel' link found on the page")
                content = self._get(url).content
                if content.startswith(XLSX_MAGIC):
                    return content
                errors.append(f"requests: response from {url} is not an .xlsx file")
            except Exception as exc:
                errors.append(f"requests: {exc}")
        if self.cfg.playwright != "never":
            try:
                return self._fetch_with_playwright(page_url)
            except Exception as exc:
                errors.append(f"playwright: {exc}")
        raise ExportValidationError(f"export failed for product {product_id} page {page}: " + "; ".join(errors))

    def _fetch_with_playwright(self, page_url: str) -> bytes:
        from playwright.sync_api import sync_playwright

        with sync_playwright() as p:
            browser = p.chromium.launch(headless=True)
            try:
                context = browser.new_context(user_agent=self.cfg.user_agent, accept_downloads=True)
                page = context.new_page()
                page.goto(page_url, timeout=self.cfg.http_timeout * 1000)
                with page.expect_download(timeout=self.cfg.http_timeout * 1000) as info:
                    page.get_by_text(re.compile(r"export\s+to\s+excel", re.I)).first.click()
                content = Path(info.value.path()).read_bytes()
            finally:
                browser.close()
        if not content.startswith(XLSX_MAGIC):
            raise ExportValidationError("downloaded file is not an .xlsx file")
        return content


def get_source(cfg: Config | None = None) -> Source:
    cfg = cfg or Config.from_env()
    if cfg.source == "fixtures":
        return FixtureSource(cfg)
    if cfg.source == "http":
        return HttpSource(cfg)
    raise ValueError(f"unknown KAMIS_SOURCE {cfg.source!r}")


# --------------------------------------------------------------------------- public API


def get_products(cfg: Config | None = None) -> list[Product]:
    return get_source(cfg).get_products()


def get_page_count(product_id: int, cfg: Config | None = None) -> int | None:
    return get_source(cfg).get_page_count(product_id)


def download_export(product_id: int, page: int, dest: Path, cfg: Config | None = None, source: Source | None = None) -> Path:
    """Download one export page to dest (atomically) and validate it. Reuses a valid existing file."""
    dest = Path(dest)
    if dest.exists():
        try:
            read_export(dest)
            return dest
        except ExportValidationError:
            log.warning("discarding invalid cached file %s", dest)
    content = (source or get_source(cfg)).fetch_export(product_id, page)
    read_export(content)
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(dest.suffix + ".part")
    tmp.write_bytes(content)
    os.replace(tmp, dest)
    return dest


def iter_pages_until_short(
    source: Source, product_id: int, per_page: int, dest_for_page, start: int = 1, stop_when=None
) -> Iterable[tuple[int, Path, ExportFile]]:
    """Download pages from `start` until a page has fewer than per_page rows (the last page),
    or until stop_when(export) returns True."""
    page = start
    while True:
        path = download_export(product_id, page, dest_for_page(page), source=source)
        export = read_export(path)
        yield page, path, export
        if len(export.rows) < per_page or (stop_when and stop_when(export)):
            return
        page += 1
