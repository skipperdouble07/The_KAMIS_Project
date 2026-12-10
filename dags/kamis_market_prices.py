"""KAMIS market prices: KAMIS Excel exports -> PostgreSQL staging -> Spark -> PostgreSQL warehouse.

Trigger with {"mode": "backfill"} once for the full history; the daily schedule runs "incremental".
Task logic lives in the kamis_pipeline package; these tasks only wire it together.
"""

from __future__ import annotations

import os
from datetime import timedelta

import pendulum
from airflow.decorators import dag, task
from airflow.models.param import Param
from airflow.operators.bash import BashOperator
from airflow.operators.python import get_current_context
from airflow.providers.postgres.hooks.postgres import PostgresHook

CONN_ID = os.environ.get("KAMIS_POSTGRES_CONN_ID", "kamis_postgres")
HTTP_POOL = os.environ.get("KAMIS_HTTP_POOL", "kamis_http")
MAX_PARALLEL_PAGES = int(os.environ.get("KAMIS_MAX_PARALLEL_PAGES", "3"))
PROJECT_DIR = os.environ.get("KAMIS_PROJECT_DIR", "/opt/kamis")


def _conn():
    return PostgresHook(postgres_conn_id=CONN_ID).get_conn()


def _cfg():
    from kamis_pipeline.config import Config

    return Config.from_env()


@dag(
    dag_id="kamis_market_prices",
    schedule=os.environ.get("KAMIS_SCHEDULE", "0 6 * * *"),
    start_date=pendulum.datetime(2026, 12, 1, tz="Africa/Nairobi"),
    catchup=False,
    max_active_runs=1,
    doc_md=__doc__,
    tags=["kamis"],
    params={
        "mode": Param("incremental", type="string", enum=["backfill", "incremental"]),
        "product_ids": Param([], type="array", description="Optional subset of KAMIS product IDs; empty = all"),
    },
    default_args={
        "retries": 3,
        "retry_delay": timedelta(minutes=1),
        "retry_exponential_backoff": True,
        "max_retry_delay": timedelta(minutes=30),
    },
)
def kamis_market_prices():
    @task
    def ensure_tables() -> None:
        from kamis_pipeline.db import ensure_tables as run_ddl

        conn = _conn()
        try:
            run_ddl(conn, _cfg())
        finally:
            conn.close()

    @task(pool=HTTP_POOL)
    def get_products() -> list[dict]:
        from kamis_pipeline.extract import get_products as fetch_products

        wanted = {int(p) for p in get_current_context()["params"]["product_ids"]}
        products = fetch_products(_cfg())
        if wanted:
            unknown = wanted - {p.product_id for p in products}
            if unknown:
                raise ValueError(f"product IDs not offered by the source: {sorted(unknown)}")
            products = [p for p in products if p.product_id in wanted]
        return [{"product_id": p.product_id, "name": p.name} for p in products]

    @task(pool=HTTP_POOL, max_active_tis_per_dag=MAX_PARALLEL_PAGES)
    def probe_pages(product: dict) -> list[dict]:
        from kamis_pipeline.extract import Product, get_source
        from kamis_pipeline.plan import plan_product_pages

        ctx = get_current_context()
        cfg = _cfg()
        conn = _conn()
        try:
            return plan_product_pages(
                conn, get_source(cfg), cfg, Product(product["product_id"], product["name"]),
                ctx["params"]["mode"], ctx["run_id"],
            )
        finally:
            conn.close()

    @task
    def build_slices(per_product: list[list[dict]]) -> list[dict]:
        return [s for slices in per_product for s in slices]

    @task(pool=HTTP_POOL, max_active_tis_per_dag=MAX_PARALLEL_PAGES)
    def extract_and_load_page(slice_: dict) -> dict:
        from kamis_pipeline.config import raw_page_path
        from kamis_pipeline.extract import download_export, read_export
        from kamis_pipeline.load_staging import load_page

        run_id = get_current_context()["run_id"]
        cfg = _cfg()
        pid, page = slice_["product_id"], slice_["page"]
        path = download_export(pid, page, raw_page_path(cfg, run_id, pid, page), cfg)
        export = read_export(path)
        conn = _conn()
        try:
            inserted = load_page(conn, export, pid, page, run_id, str(path))
        finally:
            conn.close()
        return {"product_id": pid, "page": page, "rows": inserted, "path": str(path),
                "min_date": export.min_date, "max_date": export.max_date}

    spark_transform = BashOperator(
        task_id="spark_transform",
        bash_command=(
            "spark-submit --master \"${SPARK_MASTER:-local[*]}\" "
            "--jars \"$KAMIS_JDBC_JAR\" "
            "--conf spark.driver.extraJavaOptions=-Duser.timezone=UTC "
            f"{PROJECT_DIR}/kamis_pipeline/spark/transform.py --run-id \"$KAMIS_RUN_ID\""
        ),
        env={
            "KAMIS_RUN_ID": "{{ run_id }}",
            "KAMIS_PG_HOST": "{{ conn." + CONN_ID + ".host }}",
            "KAMIS_PG_PORT": "{{ conn." + CONN_ID + ".port or 5432 }}",
            "KAMIS_PG_DB": "{{ conn." + CONN_ID + ".schema }}",
            "KAMIS_PG_USER": "{{ conn." + CONN_ID + ".login }}",
            "KAMIS_PG_PASSWORD": "{{ conn." + CONN_ID + ".password }}",
            "PYTHONPATH": PROJECT_DIR,
        },
        append_env=True,
        retries=1,
        trigger_rule="all_success",
    )

    @task(retries=0)
    def data_quality_checks() -> list[dict]:
        from kamis_pipeline.quality import assert_quality

        conn = _conn()
        try:
            results = assert_quality(conn, get_current_context()["run_id"], _cfg().per_page)
        finally:
            conn.close()
        return [{"check": r.name, "ok": r.ok, "severity": r.severity, "detail": r.detail} for r in results]

    products = get_products()
    page_lists = probe_pages.expand(product=products)
    slices = build_slices(page_lists)
    loaded = extract_and_load_page.expand(slice_=slices)
    ensure_tables() >> products
    loaded >> spark_transform >> data_quality_checks()


kamis_market_prices()
