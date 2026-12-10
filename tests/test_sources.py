"""Source tests. KAMIS_wheat.html is a real copy of the live Wheat page (saved by the user from
Kenya); PAGE_HTML is a synthetic page used for edge cases."""

import pytest

from kamis_pipeline.config import Config, format_url, raw_page_path
from kamis_pipeline.extract import (
    ExportValidationError,
    FixtureSource,
    HttpSource,
    Product,
    download_export,
    find_export_url,
    parse_page_count,
    parse_products,
    read_export,
)
from tests.conftest import REPO, WHEAT_PAGES

REAL_HTML = (REPO / "KAMIS_wheat.html").read_text(encoding="utf-8")

PAGE_HTML = """
<form><select name="product" id="product">
  <option value="">-- Select --</option>
  <option value="1">Dry Maize</option><option value="3">Wheat</option>
  <option value="4">Rice</option><option value="273">Dragon Fruit</option>
</select></form>
<a href="/site/market_export?product=3&per_page=3000">Export to Excel</a>
<ul class="pagination">
  <li><a href="https://kamis.kilimo.go.ke/site/market?product=3&per_page=3000">1</a></li>
  <li><a href="https://kamis.kilimo.go.ke/site/market/3000?product=3&per_page=3000">2</a></li>
  <li><a href="https://kamis.kilimo.go.ke/site/market/3000?product=3&per_page=3000">&gt;</a></li>
  <li><a href="https://kamis.kilimo.go.ke/site/market/6000?product=3&per_page=3000">&raquo;</a></li>
</ul>
"""


def test_real_page_products():
    products = parse_products(REAL_HTML)
    assert len(products) == 190
    ids = {p.product_id: p.name for p in products}
    assert {1: "Dry Maize", 3: "Wheat", 4: "Rice", 273: "Dragon Fruit"}.items() <= ids.items()


def test_real_page_pager_and_export_link():
    cfg = Config()
    assert parse_page_count(REAL_HTML, cfg.page_url_template, 3000) == 3  # Wheat: 3 pages
    page1 = format_url(cfg.page_url_template, cfg.base_url, 3, 1, 3000)
    assert find_export_url(REAL_HTML, page1) == format_url(cfg.export_url_template, cfg.base_url, 3, 1, 3000)


def test_parse_products_reads_dropdown():
    assert parse_products(PAGE_HTML) == [Product(1, "Dry Maize"), Product(3, "Wheat"), Product(4, "Rice"), Product(273, "Dragon Fruit")]


def test_parse_page_count_path_offset():
    assert parse_page_count(PAGE_HTML, Config().page_url_template, 3000) == 3
    assert parse_page_count("<p>no pager</p>", Config().page_url_template, 3000) is None


def test_parse_page_count_query_page():
    html = '<a href="?product=3&page=1">1</a><a href="/site/market?product=3&page=5">5</a>'
    assert parse_page_count(html, "{base}/site/market?product={product_id}&page={page}", 3000) == 5


def test_find_export_url_resolves_relative_link():
    url = find_export_url(PAGE_HTML, "https://kamis.kilimo.go.ke/site/market?product=3")
    assert url == "https://kamis.kilimo.go.ke/site/market_export?product=3&per_page=3000"


def test_page_and_export_url_templates():
    cfg = Config()
    src = HttpSource(cfg)
    assert src.page_url(3, 1) == "https://kamis.kilimo.go.ke/site/market?product=3&per_page=3000"
    assert src.page_url(3, 2) == "https://kamis.kilimo.go.ke/site/market/3000?product=3&per_page=3000"
    # export link shape reported from the live site for Wheat page 2
    assert format_url(cfg.export_url_template, cfg.base_url, 3, 2, 3000) == (
        "https://kamis.kilimo.go.ke/site/market/3000?product=3&per_page=3000&export=excel")
    assert format_url(cfg.export_url_template, cfg.base_url, 3, 1, 3000) == (
        "https://kamis.kilimo.go.ke/site/market?product=3&per_page=3000&export=excel")


def test_http_fetch_export_uses_template(monkeypatch):
    src = HttpSource(Config(playwright="never", request_delay=0))
    xlsx = WHEAT_PAGES[2].read_bytes()
    calls = []

    class Resp:
        content = xlsx

    monkeypatch.setattr(src, "_get", lambda url: calls.append(url) or Resp())
    assert src.fetch_export(3, 3) == xlsx
    assert calls == ["https://kamis.kilimo.go.ke/site/market/6000?product=3&per_page=3000&export=excel"]


def test_http_fetch_export_uses_discovered_link(monkeypatch):
    src = HttpSource(Config(playwright="never", request_delay=0, export_url_template=None))
    xlsx = WHEAT_PAGES[2].read_bytes()

    class Resp:
        def __init__(self, text="", content=b""):
            self.text, self.content = text, content

    calls = []

    def fake_get(url):
        calls.append(url)
        return Resp(content=xlsx) if "market_export" in url else Resp(text=PAGE_HTML)

    monkeypatch.setattr(src, "_get", fake_get)
    assert src.fetch_export(3, 1) == xlsx
    assert calls[1].startswith("https://kamis.kilimo.go.ke/site/market_export")


def test_http_fetch_export_rejects_html_response(monkeypatch):
    src = HttpSource(Config(playwright="never", request_delay=0, export_url_template="{base}/x?p={page}"))

    class Resp:
        content = b"<html>session expired</html>"

    monkeypatch.setattr(src, "_get", lambda url: Resp())
    with pytest.raises(ExportValidationError, match="not an .xlsx"):
        src.fetch_export(3, 1)


def test_fixture_source():
    src = FixtureSource(Config())
    assert [p.product_id for p in src.get_products()] == [1, 3, 4]
    assert src.get_page_count(3) == 3 and src.is_complete(3)
    assert src.get_page_count(4) == 1 and not src.is_complete(4)
    assert src.fetch_export(3, 3) == WHEAT_PAGES[2].read_bytes()
    with pytest.raises(ExportValidationError):
        src.fetch_export(3, 4)


def test_download_export_writes_and_reuses(tmp_path):
    cfg = Config(source="fixtures", raw_dir=tmp_path)
    dest = raw_page_path(cfg, "manual__2026-12-10T00:00:00+00:00", 3, 2)
    assert "run=manual__2026-12-10T00_00_00_00_00" in str(dest)
    path = download_export(3, 2, dest, cfg)
    assert len(read_export(path).rows) == 3000

    class Boom:
        def fetch_export(self, *a):
            raise AssertionError("should reuse the cached file")

    assert download_export(3, 2, dest, cfg, source=Boom()) == path
