import io
import os
import uuid
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parent.parent
WHEAT_PAGES = [REPO / "Market Prices - Wheat.xls", REPO / "Market Prices - Wheat 2.xls", REPO / "Market Prices - Wheat 3.xls"]
RICE = REPO / "Market Prices - Rice.xls"
MAIZE = REPO / "Market Prices - Dry Maize.xls"


def make_xlsx(rows) -> bytes:
    import openpyxl

    wb = openpyxl.Workbook()
    ws = wb.active
    for r in rows:
        ws.append(list(r))
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


@pytest.fixture
def pg_conn():
    """A clean schema set in the test database named by KAMIS_TEST_PG_DSN (skipped if unset)."""
    dsn = os.environ.get("KAMIS_TEST_PG_DSN")
    if not dsn:
        pytest.skip("KAMIS_TEST_PG_DSN not set")
    import psycopg2

    from kamis_pipeline.config import Config
    from kamis_pipeline.db import ensure_tables

    conn = psycopg2.connect(dsn)
    with conn, conn.cursor() as cur:
        cur.execute("DROP SCHEMA IF EXISTS staging CASCADE; DROP SCHEMA IF EXISTS warehouse CASCADE")
    ensure_tables(conn, Config())
    yield conn
    conn.close()


@pytest.fixture
def run_id():
    return f"test__{uuid.uuid4().hex[:8]}"
