"""Runtime configuration, read from environment variables."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass, field
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent


def _env(name: str, default: str | None = None) -> str | None:
    value = os.environ.get(name)
    return value if value not in (None, "") else default


@dataclass(frozen=True)
class Config:
    source: str = "http"
    base_url: str = "https://kamis.kilimo.go.ke"
    per_page: int = 3000
    # Placeholders: {base}, {product_id}, {per_page}, {page} (1-based) and {offset}
    # ((page - 1) * per_page). The export URL shape was reported by the user from the live
    # site (/site/market/3000?product=3&per_page=3000&export=excel): the path segment is
    # assumed to be a row offset (CodeIgniter-style pager). See README "Unverified".
    page_url_template: str = "{base}/site/market/{offset}?product={product_id}&per_page={per_page}"
    export_url_template: str | None = "{base}/site/market/{offset}?product={product_id}&per_page={per_page}&export=excel"
    playwright: str = "auto"  # auto | always | never
    user_agent: str = "KAMIS-data-pipeline/0.1 (research; low request rate)"
    http_timeout: int = 120
    http_retries: int = 4
    http_backoff: float = 2.0
    request_delay: float = 1.0
    fixture_manifest: Path = field(default_factory=lambda: REPO_ROOT / "fixtures" / "manifest.json")
    raw_dir: Path = field(default_factory=lambda: REPO_ROOT / "data" / "raw")
    sql_dir: Path = field(default_factory=lambda: REPO_ROOT / "sql")

    @classmethod
    def from_env(cls) -> "Config":
        d = cls()
        return cls(
            source=_env("KAMIS_SOURCE", d.source),
            base_url=_env("KAMIS_BASE_URL", d.base_url).rstrip("/"),
            per_page=int(_env("KAMIS_PER_PAGE", str(d.per_page))),
            page_url_template=_env("KAMIS_PAGE_URL_TEMPLATE", d.page_url_template),
            export_url_template=_env("KAMIS_EXPORT_URL_TEMPLATE", d.export_url_template),
            playwright=_env("KAMIS_PLAYWRIGHT", d.playwright),
            user_agent=_env("KAMIS_USER_AGENT", d.user_agent),
            http_timeout=int(_env("KAMIS_HTTP_TIMEOUT", str(d.http_timeout))),
            http_retries=int(_env("KAMIS_HTTP_RETRIES", str(d.http_retries))),
            http_backoff=float(_env("KAMIS_HTTP_BACKOFF", str(d.http_backoff))),
            request_delay=float(_env("KAMIS_REQUEST_DELAY", str(d.request_delay))),
            fixture_manifest=Path(_env("KAMIS_FIXTURE_MANIFEST", str(d.fixture_manifest))),
            raw_dir=Path(_env("KAMIS_RAW_DIR", str(d.raw_dir))),
            sql_dir=Path(_env("KAMIS_SQL_DIR", str(d.sql_dir))),
        )


def safe_run_id(run_id: str) -> str:
    return re.sub(r"[^A-Za-z0-9_.-]", "_", run_id)


def raw_page_path(cfg: Config, run_id: str, product_id: int, page: int) -> Path:
    return cfg.raw_dir / f"product={product_id}" / f"run={safe_run_id(run_id)}" / f"page_{page:03d}.xlsx"
