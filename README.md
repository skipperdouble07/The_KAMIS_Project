# The_KAMIS_Project

Data pipeline that moves commodity market prices from the Kenya Agricultural Market Information
System ([KAMIS](https://kamis.kilimo.go.ke/), *Market prices → Commodity Prices*) into a
PostgreSQL data warehouse.

```
KAMIS website ──"Export to Excel"──▶ raw .xlsx files ──▶ PostgreSQL staging ──Spark──▶ PostgreSQL warehouse
                    (Python)          (raw storage)       (raw text copy)     (PySpark)   (star schema)
```

Orchestrated by one Airflow DAG, `kamis_market_prices`, with a `mode` parameter:
`backfill` (full history, run once) or `incremental` (the daily schedule).

## Repository layout

| Path | What it is |
|---|---|
| `kamis_pipeline/extract.py` | `get_products()`, `get_page_count()`, `download_export()` (requests first, Playwright fallback), `read_export()` |
| `kamis_pipeline/plan.py` | Which pages a run fetches per product (backfill vs incremental) |
| `kamis_pipeline/load_staging.py` | Idempotent staging loader + load audit |
| `kamis_pipeline/spark/transform.py` | PySpark job: staging → warehouse |
| `kamis_pipeline/quality.py` | Data-quality checks run at the end of each DAG run |
| `sql/staging.sql`, `sql/warehouse.sql` | DDL (run by the `ensure_tables` task) |
| `dags/kamis_market_prices.py` | Airflow DAG (thin wrappers around the package) |
| `fixtures/manifest.json` | Offline source built from the sample exports in the repo root |
| `tests/` | Unit and integration tests; the sample exports are the fixtures |
| `docker-compose.yml`, `docker/Dockerfile` | Local stack: Airflow + Spark (local mode) + 2 PostgreSQL instances |
| `Market Prices - *.xls` | Real KAMIS exports (sample data / test fixtures) |

## The source and what we know about it

- No API. The only route is **Export to Excel**, one product and one page at a time, at most
  3000 rows per page, newest date first.
- The exports are named `.xls` but are really **`.xlsx`** (Open XML). `read_export()` checks the
  zip signature and reads every cell as text with `openpyxl`, so values reach staging unchanged
  (numeric cells become their text form, empty cells become NULL).
- Header must be exactly `Commodity, Classification, Grade, Sex, Market, Wholesale, Retail,
  Supply Volume, County, Date`; anything else fails the page task.
- Product IDs are not contiguous, so the product list is scraped from the Product dropdown.

### Sample data (verified)

| File | Product (ID) | Rows | Dates |
|---|---|---|---|
| `Market Prices - Wheat.xls` | Wheat (3), page 1 | 3000 | 2022-05-14 → 2026-12-09 |
| `Market Prices - Wheat 2.xls` | Wheat (3), page 2 | 3000 | 2011-03-14 → 2022-05-13 |
| `Market Prices - Wheat 3.xls` | Wheat (3), page 3 | 926 | 2008-01-07 → 2011-03-14 |
| `Market Prices - Rice.xls` | Rice (4), page 1 of 5 | 3000 | 2024-08-25 → 2026-12-09 |
| `Market Prices - Dry Maize.xls` | Dry Maize (1), page 1 of 5 | 3000 | 2025-06-21 → 2026-12-09 |

Wheat has 367 exact duplicate rows out of 6,926 (6,559 distinct), all within a page. Other
observations: Wheat page 3 has no retail prices (`" - "`, untrimmed) and no supply volumes; one Rice
row is classified `Yellow Maize` (Taveta Retail Market, 2024-09-28); one Wheat page-2 row has
`Sex = Male`; every price seen is per `Kg`.

### What has been checked against the live site

The build environment cannot reach kamis.kilimo.go.ke (TCP connections time out; other sites
work), so the HTTP code path has **not been run against the live site**. A copy of the live Wheat
page (`KAMIS_wheat.html`, saved from Kenya with a plain `Invoke-WebRequest`) and an export link
copied from the site were used instead:

| Item | Status | Default (override with env var) |
|---|---|---|
| Product dropdown | **Checked** (saved page): `<select name="product" id="selProduct">`, 190 products, value = product ID (e.g. 1 Dry Maize, 3 Wheat, 4 Rice, 273 Dragon Fruit) | — |
| Paging | **Checked** (saved page): CodeIgniter pager; page 1 is `/site/market?product=3&per_page=3000`, page N is `/site/market/<(N-1)*3000>?...` | `KAMIS_PAGE_URL_TEMPLATE={base}/site/market{offset_segment}?product={product_id}&per_page={per_page}` |
| Export URL | **Checked** (saved page + link copied from page 2): the page URL plus `&export=excel` | `KAMIS_EXPORT_URL_TEMPLATE={base}/site/market{offset_segment}?product={product_id}&per_page={per_page}&export=excel` |
| Page count | Highest page in the pager links. The last linked page is always downloaded to confirm it is short; if it is full, fetching continues until a short page (the pager may show only a window of links) | — |
| Plain HTTP works | Page HTML: yes (fetched without a browser). Export download with plain HTTP: **not yet confirmed**. If the response is not an .xlsx, the Playwright fallback opens the page in headless Chromium and clicks "Export to Excel" | `KAMIS_PLAYWRIGHT=auto\|always\|never` |
| Reachability from outside Kenya | **Fails** from the build environment; run the pipeline from a network that can reach the site | — |

Templates accept `{base}`, `{product_id}`, `{per_page}`, `{page}` (1-based), `{offset}`
(`(page-1)*per_page`) and `{offset_segment}` (empty on page 1, `/<offset>` after). The pager parser
follows the page template. The Playwright fallback needs
`pip install playwright && playwright install --with-deps chromium` (not in the image by default).

Politeness: one request at a time per task (`KAMIS_REQUEST_DELAY`, default 1 s), at most
`KAMIS_MAX_PARALLEL_PAGES` (default 3) concurrent tasks via the `kamis_http` pool, retries with
exponential backoff on 429/5xx, and a descriptive `KAMIS_USER_AGENT`.

## Staging (`staging` schema)

`staging.kamis_market_prices` is a **raw copy**: the 10 columns as text exactly as exported, plus
`product_id`, `source_page`, `source_row` (1-based row within the page), `source_file`, `run_id`,
`loaded_at`. No unique constraint, so source duplicates are kept (`source_row` tells them apart).

- Loading a page deletes and re-inserts the `(product_id, source_page, run_id)` slice in one
  transaction, so task retries never double-load.
- Incremental runs re-stage recent records that earlier runs already staged. That is expected; the
  transform keeps the latest run's version.
- All rows of a run share one `loaded_at`: the time the run was first planned. Retrying or clearing
  an old run keeps that time, so its data never looks newer than a later run's.
- `staging.load_audit` (one row per page: rows read/inserted, first/last/min/max date, sort order,
  file hash) and `staging.run_product` (pages planned per product per run) feed the DQ checks.

## Orchestration (`dags/kamis_market_prices.py`)

```
ensure_tables ─▶ get_products ─▶ probe_pages[product] ─▶ build_slices ─▶ extract_and_load_page[(product, page)] ─▶ spark_transform ─▶ data_quality_checks
                                 (mapped, level 1)                        (mapped, level 2)
```

1. `ensure_tables` runs the DDL (`CREATE ... IF NOT EXISTS`).
2. `get_products` scrapes the dropdown; optional `product_ids` param limits the run.
3. `probe_pages` (mapped over products):
   - `backfill`: every page, count from the pager.
   - `incremental`: page 1, then the next page while the fetched page has no row older than the
     product's last loaded date, so a busy period can't leave a gap. The last loaded date only
     counts earlier runs that loaded every page they planned, so a failed run's gap is refetched.
     A product with no earlier data gets every page. Pages downloaded while probing are cached and reused by step 4.
4. `build_slices` flattens the per-product lists into `(product, page)` slices.
5. `extract_and_load_page` (mapped over slices): download → validate → write raw file → load staging.
   Only paths and counts go through XCom.
6. `spark_transform` (`all_success`: any failed page fails the run) runs `spark-submit` on the
   transform for this run's rows.
7. `data_quality_checks` fails the run on any error-level check.

Concurrency: pool `kamis_http` (created by `airflow-init`) plus `max_active_tis_per_dag`;
`max_active_runs=1`. Retries: 3 with exponential backoff (max 30 min). Raw files are written to
`$KAMIS_RAW_DIR/product=<id>/run=<run_id>/page_NNN.xlsx`.

## Transformation (`kamis_pipeline/spark/transform.py`)

Reads staging over JDBC (only the current run's rows, or everything with `--rebuild`) and:

- Parses `Wholesale`/`Retail` (`165.00/Kg`) into price + unit; `-`/blank → NULL. Parses
  `Supply Volume` to numeric (unit not stated by the source; stored as-is). Parses `Date`
  (`YYYY-MM-DD`).
- Normalises whitespace in all text; `-`/blank in Classification, Grade, Sex → `N/A` member.
- **Business key:** product, classification, grade, sex, market, county, date.
- **Latest version wins:** per key, only rows from the most recent run (by `loaded_at`) that staged
  it are used. Rerunning an older run never overwrites or re-quarantines keys a newer run owns.
- **Boundary date of a partial run is held back:** when a run stopped before the last page
  (incremental, or a partial source), rows dated the oldest date on its last page may continue on
  the next page, so that run's rows for that date are not used; earlier runs' versions stay.
- **Exact duplicates** collapse to one row (`duplicate_count` keeps how many source rows there were).
- **Same key, different values** (e.g. two supply volumes) are **not guessed**: every variant goes
  to `warehouse.quarantine_market_price` (`reason = conflicting_values`) and the key is left out of
  the fact table until a rule is agreed. Rows with a missing/unparseable key column go to quarantine
  with `reason = invalid_key`.
- **Suspect values are flagged, not dropped**, in `dq_flag` (comma-separated):
  `no_price`, `non_positive_price`, `negative_supply_volume`, `wholesale_gt_retail`,
  `retail_gt_ratio_x_wholesale` (retail > 3× wholesale, `KAMIS_DQ_MAX_RETAIL_RATIO`),
  `unit_not_kg`, `unit_mismatch`, `fractional_price` (cents not a multiple of 25, e.g. 56.67 —
  likely derived from a bag price), `unparseable_*`.

### Warehouse model (`warehouse` schema)

| Table | Contents |
|---|---|
| `dim_product` | product_id (KAMIS ID), product_name |
| `dim_classification` | classification, grade, sex |
| `dim_market` | market, county |
| `dim_date` | yyyymmdd key, calendar attributes |
| `fact_market_price` | dimension keys, `wholesale_price`/`wholesale_unit`, `retail_price`/`retail_unit`, `price_unit`, `supply_volume`, `dq_flag`, `duplicate_count`, lineage (`run_id`, `source_page`, `source_row`, `source_loaded_at`) |
| `quarantine_market_price` | rows held back (conflicting values / invalid key) with lineage |
| `transform_audit` | per-run counts used by the DQ checks |

Facts are upserted on the business key, and an update only applies when the incoming row is at
least as new (`source_loaded_at`), so reruns — including reruns of an older run — are idempotent.

## Data quality (`kamis_pipeline/quality.py`)

Error level (fail the run): every planned page loaded; rows read from each export = rows inserted =
rows in staging; no empty pages; dates descending within each page and across page boundaries;
only the last page may have fewer than 3000 rows, and when every page of a product was fetched the
last page must have fewer than 3000; the transform read every staged row; business keys = fact
rows + conflicting keys; fact and quarantine row counts match the transform.
Info level: dedup summary and counts per `dq_flag`.

## Running locally

Requirements: Docker with Compose, ~6 GB RAM.

```bash
docker compose up -d --build        # Airflow UI on http://localhost:8080 (admin / admin)
```

By default the stack uses **`KAMIS_SOURCE=fixtures`** (the sample exports), because the live site
was not reachable while this was built. To use the live site:

```bash
KAMIS_SOURCE=http docker compose up -d
```

**Backfill** (once):

```bash
docker compose exec airflow-scheduler airflow dags unpause kamis_market_prices
docker compose exec airflow-scheduler airflow dags trigger kamis_market_prices --conf '{"mode": "backfill"}'
```

**Incremental**: the DAG is scheduled daily at 06:00 Africa/Nairobi (`KAMIS_SCHEDULE`) in
`incremental` mode, or trigger manually with `--conf '{"mode": "incremental"}'`. Limit a run to some
products with `"product_ids": [3, 4]`.

**Rebuild the warehouse from all of staging** (e.g. after changing cleaning rules):

```bash
docker compose exec airflow-scheduler bash -c 'KAMIS_PG_HOST=kamis-db KAMIS_PG_DB=kamis KAMIS_PG_USER=kamis KAMIS_PG_PASSWORD=kamis \
  spark-submit --jars $KAMIS_JDBC_JAR /opt/kamis/kamis_pipeline/spark/transform.py --rebuild'
```

The warehouse database is exposed on `localhost:5433` (user/password/db `kamis`). Both ports are
bound to 127.0.0.1; change the default passwords (`KAMIS_DB_PASSWORD`, `AIRFLOW_ADMIN_PASSWORD`)
before exposing them. Passwords must be URL-safe (they are embedded in `AIRFLOW_CONN_KAMIS_POSTGRES`).

### Configuration

| Setting | Where | Default |
|---|---|---|
| Airflow connection `kamis_postgres` | `AIRFLOW_CONN_KAMIS_POSTGRES` | `postgresql://kamis:kamis@kamis-db:5432/kamis` |
| Connection ID used by the DAG | `KAMIS_POSTGRES_CONN_ID` | `kamis_postgres` |
| Source | `KAMIS_SOURCE` | `http` (compose: `fixtures`) |
| Raw file storage | `KAMIS_RAW_DIR` | `/opt/kamis-data/raw` (Docker volume `kamis-raw`) |
| Page size | `KAMIS_PER_PAGE` | 3000 |
| Parallel page downloads | `KAMIS_MAX_PARALLEL_PAGES` | 3 |
| Spark master | `SPARK_MASTER` | `local[2]` |
| JDBC driver jar | `KAMIS_JDBC_JAR` | `/opt/spark-jars/postgresql-42.7.4.jar` (in the image) |

## Tests

```bash
pip install -r requirements-dev.txt          # needs Java 17 for the Spark tests
pytest                                        # unit tests
# integration tests (staging loader, planning, DQ, end-to-end Spark → PostgreSQL):
export KAMIS_TEST_PG_DSN=postgresql://kamis:kamis@localhost:5433/kamis   # WARNING: drops the staging/warehouse schemas
export KAMIS_JDBC_JAR=/path/to/postgresql-42.7.4.jar
pytest
```

The integration tests drop and recreate the `staging` and `warehouse` schemas: point
`KAMIS_TEST_PG_DSN` at a throwaway database.

## Assumptions

- Staging and warehouse are two schemas in one PostgreSQL database (`kamis`); Airflow's metadata
  lives in a separate PostgreSQL instance.
- Spark runs in local mode inside the Airflow worker; point `SPARK_MASTER` at a cluster to scale out
  (the JDBC jar and `kamis_pipeline` must then be available to the executors).
- The latest run's version of a record is the truth; records that drop off page 1 keep their last
  loaded version.
- Conflicting same-key rows are quarantined rather than resolved (open question below).
- `price_unit` is the common unit of wholesale/retail, NULL when they differ (each unit is also kept).
- `Supply Volume` has no unit in the export; it is stored as a plain number.
- Raw export files are kept indefinitely in `KAMIS_RAW_DIR`; add a retention job once a policy exists.

## Known risks and open questions

- **Live site untested** (see above): paging scheme, export URL behaviour, dropdown markup, whether
  plain HTTP works, and access from outside Kenya (it timed out from the build environment).
- **Sort stability while paging:** if new rows are published during a backfill, page boundaries
  shift. Rows then appear twice (collapsed as duplicates) or, in the worst case, are skipped
  until the next run; the page-boundary DQ check catches order breaks but not every shift.
- **Rule for same-key rows with different values** is not agreed; they wait in quarantine. In the
  sample files this is common: 140 keys (447 rows, about 3.5% of rows) have two or more rows for the
  same product, classification, market and date with different prices or supply volumes, usually
  on adjacent rows (e.g. Dry Maize, Ahero, 2026-03-03: supply 2000 vs 25000 at the same prices).
  They may be separate traders' reports; averaging, keeping the first row, or adding a row number
  to the key are all possible rules.
- **Units:** only `Kg` seen so far; other products may use other units (flagged `unit_not_kg`).
- **Retention and location of raw files** (local volume vs object storage) to be decided.
- **Refresh time:** latest data seen is dated the previous day; the 06:00 EAT schedule is a guess.
