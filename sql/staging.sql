-- Staging: a raw copy of every export. Nothing is dropped, filtered, de-duplicated or corrected here.
CREATE SCHEMA IF NOT EXISTS staging;

CREATE TABLE IF NOT EXISTS staging.kamis_market_prices (
    -- raw columns, text, exactly as exported
    commodity        text,
    classification   text,
    grade            text,
    sex              text,
    market           text,
    wholesale        text,
    retail           text,
    supply_volume    text,
    county           text,
    "date"           text,
    -- load metadata
    product_id       integer NOT NULL,
    source_page      integer NOT NULL,
    source_row       integer NOT NULL,   -- 1-based row position within the page (header excluded)
    source_file      text,
    run_id           text NOT NULL,
    loaded_at        timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS ix_kamis_market_prices_slice
    ON staging.kamis_market_prices (product_id, source_page, run_id);
CREATE INDEX IF NOT EXISTS ix_kamis_market_prices_run
    ON staging.kamis_market_prices (run_id);

-- One row per product in a run: what the run intended to fetch.
CREATE TABLE IF NOT EXISTS staging.run_product (
    run_id          text NOT NULL,
    product_id      integer NOT NULL,
    product_name    text,
    mode            text NOT NULL,          -- backfill | incremental
    pages_planned   integer NOT NULL,
    all_pages       boolean NOT NULL,       -- true when every page of the product was fetched
    last_loaded_date text,                  -- max staged date before this run (incremental)
    recorded_at     timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, product_id)
);

-- One row per loaded page: used for reconciliation and page-order checks.
CREATE TABLE IF NOT EXISTS staging.load_audit (
    run_id          text NOT NULL,
    product_id      integer NOT NULL,
    source_page     integer NOT NULL,
    source_file     text,
    file_sha256     text,
    rows_read       integer NOT NULL,
    rows_inserted   integer NOT NULL,
    first_date      text,                   -- date on the first row of the page
    last_date       text,                   -- date on the last row of the page
    min_date        text,
    max_date        text,
    is_descending   boolean,
    loaded_at       timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, product_id, source_page)
);
