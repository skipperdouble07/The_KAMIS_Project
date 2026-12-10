"""PostgreSQL helpers (psycopg2)."""

from __future__ import annotations

import os
from pathlib import Path

from kamis_pipeline.config import Config

DDL_FILES = ("staging.sql", "warehouse.sql")


def connect(dsn: str | None = None):
    import psycopg2

    return psycopg2.connect(dsn or os.environ["KAMIS_PG_DSN"])


def ensure_tables(conn, cfg: Config | None = None) -> None:
    sql_dir = Path((cfg or Config.from_env()).sql_dir)
    with conn, conn.cursor() as cur:
        cur.execute("SELECT pg_advisory_xact_lock(hashtext('kamis_ensure_tables'))")
        for name in DDL_FILES:
            cur.execute((sql_dir / name).read_text())
