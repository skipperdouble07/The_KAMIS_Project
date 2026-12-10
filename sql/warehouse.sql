-- Warehouse: star schema loaded by the Spark job (kamis_pipeline/spark/transform.py).
CREATE SCHEMA IF NOT EXISTS warehouse;

CREATE TABLE IF NOT EXISTS warehouse.dim_product (
    product_id      integer PRIMARY KEY,    -- KAMIS product ID
    product_name    text NOT NULL
);

-- '-' and blanks in the source become the explicit member 'N/A'.
CREATE TABLE IF NOT EXISTS warehouse.dim_classification (
    classification_id serial PRIMARY KEY,
    classification  text NOT NULL,
    grade           text NOT NULL,
    sex             text NOT NULL,
    UNIQUE (classification, grade, sex)
);

CREATE TABLE IF NOT EXISTS warehouse.dim_market (
    market_id       serial PRIMARY KEY,
    market          text NOT NULL,
    county          text NOT NULL,
    UNIQUE (market, county)
);

CREATE TABLE IF NOT EXISTS warehouse.dim_date (
    date_key        integer PRIMARY KEY,    -- yyyymmdd
    full_date       date NOT NULL UNIQUE,
    year            smallint NOT NULL,
    quarter         smallint NOT NULL,
    month           smallint NOT NULL,
    month_name      text NOT NULL,
    day             smallint NOT NULL,
    day_of_week     smallint NOT NULL,      -- ISO: 1 = Monday
    iso_week        smallint NOT NULL
);

-- Grain (business key): product, classification/grade/sex, market/county, date.
CREATE TABLE IF NOT EXISTS warehouse.fact_market_price (
    product_id        integer NOT NULL REFERENCES warehouse.dim_product,
    classification_id integer NOT NULL REFERENCES warehouse.dim_classification,
    market_id         integer NOT NULL REFERENCES warehouse.dim_market,
    date_key          integer NOT NULL REFERENCES warehouse.dim_date,
    wholesale_price   numeric(14, 2),
    wholesale_unit    text,
    retail_price      numeric(14, 2),
    retail_unit       text,
    price_unit        text,                 -- common unit of wholesale/retail (NULL if they differ)
    supply_volume     numeric(18, 2),
    dq_flag           text,                 -- comma-separated suspect-value flags, NULL when clean
    duplicate_count   integer NOT NULL,     -- exact-duplicate source rows collapsed into this row
    run_id            text NOT NULL,
    source_page       integer NOT NULL,
    source_row        integer NOT NULL,
    source_loaded_at  timestamptz NOT NULL,
    updated_at        timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (product_id, classification_id, market_id, date_key)
);

CREATE INDEX IF NOT EXISTS ix_fact_market_price_run ON warehouse.fact_market_price (run_id);

-- Rows kept out of the fact table:
-- 'duplicate_key_dropped': same business key, different values; the first listed variant is the fact.
-- 'invalid_key': a business-key column (e.g. date) is missing or unparseable.
CREATE TABLE IF NOT EXISTS warehouse.quarantine_market_price (
    product_id        integer NOT NULL,
    product_name      text,
    classification    text,
    grade             text,
    sex               text,
    market            text,
    county            text,
    price_date        date,
    raw_date          text,
    wholesale_price   numeric(14, 2),
    wholesale_unit    text,
    retail_price      numeric(14, 2),
    retail_unit       text,
    supply_volume     numeric(18, 2),
    reason            text NOT NULL,
    dq_flag           text,
    duplicate_count   integer NOT NULL,
    run_id            text NOT NULL,
    source_page       integer NOT NULL,
    source_row        integer NOT NULL,
    source_loaded_at  timestamptz NOT NULL,
    quarantined_at    timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS ix_quarantine_run ON warehouse.quarantine_market_price (run_id);

CREATE TABLE IF NOT EXISTS warehouse.transform_audit (
    run_id            text PRIMARY KEY,
    scope             text NOT NULL,        -- run | rebuild
    staging_rows      bigint NOT NULL,      -- staging rows read
    candidate_rows    bigint NOT NULL,      -- rows from the latest run per key
    distinct_rows     bigint NOT NULL,      -- after collapsing exact duplicates
    business_keys     bigint NOT NULL,
    fact_rows         bigint NOT NULL,      -- clean keys sent to the fact upsert
    fact_rows_applied bigint NOT NULL,      -- rows actually inserted/updated (older versions are skipped)
    duplicate_keys    bigint NOT NULL,      -- keys with several variants (first kept, rest dropped)
    invalid_key_rows  bigint NOT NULL,
    quarantine_rows   bigint NOT NULL,
    flagged_rows      bigint NOT NULL,
    finished_at       timestamptz NOT NULL DEFAULT now()
);
