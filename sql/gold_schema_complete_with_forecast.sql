-- ============================================================
-- gold_schema_complete_with_forecast.sql
-- Recriação limpa da camada Gold para o projeto CS2 Skins/CDGE
-- ============================================================

CREATE SCHEMA IF NOT EXISTS gold;

CREATE TABLE IF NOT EXISTS gold.dim_tempo (
    date_key        INTEGER PRIMARY KEY,
    full_date       DATE UNIQUE NOT NULL,
    year            INTEGER NOT NULL,
    quarter         INTEGER NOT NULL,
    month           INTEGER NOT NULL,
    month_name      TEXT NOT NULL,
    week_of_year    INTEGER NOT NULL,
    day_of_month    INTEGER NOT NULL,
    day_of_week     INTEGER NOT NULL,
    day_name        TEXT NOT NULL,
    is_weekend      BOOLEAN NOT NULL
);

CREATE TABLE IF NOT EXISTS gold.dim_fonte (
    source_key      SERIAL PRIMARY KEY,
    source_name     TEXT UNIQUE NOT NULL,
    source_type     TEXT NOT NULL,
    source_system   TEXT NOT NULL,
    description     TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS gold.dim_skin (
    skin_key          SERIAL PRIMARY KEY,
    market_hash_name TEXT UNIQUE NOT NULL,
    weapon_type      TEXT,
    skin_name        TEXT,
    exterior         TEXT,
    is_stattrak      BOOLEAN NOT NULL DEFAULT false,
    is_souvenir      BOOLEAN NOT NULL DEFAULT false,
    first_seen_at    TIMESTAMP,
    last_seen_at     TIMESTAMP,
    record_source    TEXT,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_dim_skin_market_hash_name
    ON gold.dim_skin (market_hash_name);

CREATE TABLE IF NOT EXISTS gold.dim_raridade (
    rarity_key     SERIAL PRIMARY KEY,
    rarity_name    TEXT UNIQUE NOT NULL,
    rarity_color   TEXT,
    rarity_rank    INTEGER
);

CREATE TABLE IF NOT EXISTS gold.dim_vendedor (
    seller_key          SERIAL PRIMARY KEY,
    seller_external_id  TEXT UNIQUE NOT NULL,
    seller_name         TEXT,
    first_seen_at       TIMESTAMP,
    last_seen_at        TIMESTAMP,
    record_source       TEXT,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS gold.dim_search_term (
    search_term_key SERIAL PRIMARY KEY,
    search_term     TEXT UNIQUE NOT NULL,
    category        TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS gold.dim_forecast_model (
    forecast_model_key SERIAL PRIMARY KEY,
    model_name         TEXT UNIQUE NOT NULL,
    model_type         TEXT NOT NULL,
    target_variable    TEXT NOT NULL,
    feature_set        TEXT,
    description        TEXT,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS gold.fact_listing_snapshot (
    listing_id          TEXT PRIMARY KEY,
    skin_key            INTEGER NOT NULL REFERENCES gold.dim_skin(skin_key),
    seller_key          INTEGER REFERENCES gold.dim_vendedor(seller_key),
    rarity_key          INTEGER REFERENCES gold.dim_raridade(rarity_key),
    source_key          INTEGER NOT NULL REFERENCES gold.dim_fonte(source_key),
    date_key            INTEGER NOT NULL REFERENCES gold.dim_tempo(date_key),
    listed_at           TIMESTAMPTZ,
    price_eur           NUMERIC(18,6),
    float_value         NUMERIC(18,8),
    paint_seed          INTEGER,
    paint_index         INTEGER,
    wear_name           TEXT,
    source_record_id    TEXT,
    record_hash         TEXT,
    gold_loaded_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_fact_listing_snapshot_skin_date
    ON gold.fact_listing_snapshot (skin_key, date_key);

CREATE TABLE IF NOT EXISTS gold.fact_price_history_daily (
    skin_key            INTEGER NOT NULL REFERENCES gold.dim_skin(skin_key),
    date_key            INTEGER NOT NULL REFERENCES gold.dim_tempo(date_key),
    source_key          INTEGER NOT NULL REFERENCES gold.dim_fonte(source_key),
    avg_price_eur       NUMERIC(18,6),
    min_price_eur       NUMERIC(18,6),
    max_price_eur       NUMERIC(18,6),
    close_price_eur     NUMERIC(18,6),
    scm_volume          INTEGER,
    source_record_count INTEGER,
    record_hash         TEXT,
    gold_loaded_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (skin_key, date_key, source_key)
);

CREATE INDEX IF NOT EXISTS idx_fact_price_history_daily_date
    ON gold.fact_price_history_daily (date_key);

CREATE TABLE IF NOT EXISTS gold.fact_search_trends_daily (
    search_term_key INTEGER NOT NULL REFERENCES gold.dim_search_term(search_term_key),
    date_key        INTEGER NOT NULL REFERENCES gold.dim_tempo(date_key),
    source_key      INTEGER NOT NULL REFERENCES gold.dim_fonte(source_key),
    search_interest INTEGER NOT NULL CHECK (search_interest BETWEEN 0 AND 100),
    ingestion_time  TIMESTAMPTZ,
    record_hash     TEXT,
    gold_loaded_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (search_term_key, date_key, source_key)
);

CREATE INDEX IF NOT EXISTS idx_fact_search_trends_daily_date
    ON gold.fact_search_trends_daily (date_key);

CREATE TABLE IF NOT EXISTS gold.fact_skin_market_daily (
    skin_key                  INTEGER NOT NULL REFERENCES gold.dim_skin(skin_key),
    date_key                  INTEGER NOT NULL REFERENCES gold.dim_tempo(date_key),
    listings_count            INTEGER NOT NULL DEFAULT 0,
    sellers_count             INTEGER NOT NULL DEFAULT 0,
    avg_listing_price_eur      NUMERIC(18,6),
    min_listing_price_eur      NUMERIC(18,6),
    max_listing_price_eur      NUMERIC(18,6),
    median_listing_price_eur   NUMERIC(18,6),
    historical_price_eur       NUMERIC(18,6),
    scm_volume                 INTEGER,
    price_volatility_7d        NUMERIC(18,6),
    price_change_1d_pct        NUMERIC(18,6),
    price_change_7d_pct        NUMERIC(18,6),
    supply_pressure_index      NUMERIC(18,6),
    demand_proxy_index         NUMERIC(18,6),
    gold_loaded_at             TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (skin_key, date_key)
);

CREATE INDEX IF NOT EXISTS idx_fact_skin_market_daily_date
    ON gold.fact_skin_market_daily (date_key);

CREATE TABLE IF NOT EXISTS gold.fact_market_forecast_daily (
    forecast_key               BIGSERIAL PRIMARY KEY,
    skin_key                   INTEGER NOT NULL REFERENCES gold.dim_skin(skin_key),
    forecast_model_key          INTEGER NOT NULL REFERENCES gold.dim_forecast_model(forecast_model_key),
    source_key                 INTEGER NOT NULL REFERENCES gold.dim_fonte(source_key),
    forecast_run_date_key       INTEGER NOT NULL REFERENCES gold.dim_tempo(date_key),
    target_date_key             INTEGER NOT NULL REFERENCES gold.dim_tempo(date_key),
    horizon_days                INTEGER NOT NULL,
    target_variable             TEXT NOT NULL,
    predicted_price_eur         NUMERIC(18,6),
    lower_price_eur             NUMERIC(18,6),
    upper_price_eur             NUMERIC(18,6),
    predicted_volume            NUMERIC(18,6),
    predicted_volatility_7d     NUMERIC(18,6),
    actual_price_eur            NUMERIC(18,6),
    actual_volume               NUMERIC(18,6),
    abs_error_price_eur         NUMERIC(18,6),
    ape_price_pct               NUMERIC(18,6),
    model_mae                   NUMERIC(18,6),
    model_rmse                  NUMERIC(18,6),
    model_mape                  NUMERIC(18,6),
    train_start_date            DATE,
    train_end_date              DATE,
    forecast_created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (
        skin_key,
        forecast_model_key,
        source_key,
        forecast_run_date_key,
        target_date_key,
        horizon_days,
        target_variable
    )
);

CREATE INDEX IF NOT EXISTS idx_fact_market_forecast_daily_target_date
    ON gold.fact_market_forecast_daily (target_date_key);

CREATE TABLE IF NOT EXISTS gold.etl_run_log (
    run_id          BIGSERIAL PRIMARY KEY,
    pipeline_name   TEXT NOT NULL,
    source_schema   TEXT,
    target_schema   TEXT,
    started_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    ended_at        TIMESTAMPTZ,
    status          TEXT NOT NULL,
    rows_inserted   INTEGER,
    rows_updated    INTEGER,
    error_message   TEXT
);

INSERT INTO gold.dim_fonte (source_name, source_type, source_system, description)
VALUES
    ('CSFloat API', 'STREAMING_API', 'Kafka + CSFloat API', 'Listings de mercado recolhidos em streaming'),
    ('Kaggle Historical CSV', 'BATCH_CSV', 'Kaggle dataset', 'Histórico de preços do mercado'),
    ('SerpApi Google Trends', 'EXTERNAL_API', 'SerpApi Google Trends', 'Interesse de pesquisa por termos relacionados com CS2'),
    ('Forecasting Pipeline', 'ML_FORECAST', 'Python forecasting pipeline', 'Previsões produzidas a partir da camada Gold')
ON CONFLICT (source_name) DO UPDATE SET
    source_type = EXCLUDED.source_type,
    source_system = EXCLUDED.source_system,
    description = EXCLUDED.description;

INSERT INTO gold.dim_raridade (rarity_name, rarity_rank)
VALUES
    ('Unknown', 999),
    ('Consumer Grade', 1),
    ('Industrial Grade', 2),
    ('Mil-Spec', 3),
    ('Restricted', 4),
    ('Classified', 5),
    ('Covert', 6),
    ('Contraband', 7)
ON CONFLICT (rarity_name) DO UPDATE SET
    rarity_rank = EXCLUDED.rarity_rank;

INSERT INTO gold.dim_forecast_model (
    model_name,
    model_type,
    target_variable,
    feature_set,
    description
)
VALUES (
    'Random Forest Market Forecast v1',
    'RandomForestRegressor',
    'historical_price_eur',
    'lags, rolling means, rolling std, volume, calendar features, Google Trends',
    'Modelo de previsão de preço agregado do mercado'
)
ON CONFLICT (model_name) DO UPDATE SET
    model_type = EXCLUDED.model_type,
    target_variable = EXCLUDED.target_variable,
    feature_set = EXCLUDED.feature_set,
    description = EXCLUDED.description;

CREATE OR REPLACE VIEW gold.vw_market_forecast_daily AS
SELECT
    f.forecast_key,
    ds.market_hash_name,
    fm.model_name,
    run_dt.full_date AS forecast_run_date,
    target_dt.full_date AS target_date,
    f.horizon_days,
    f.predicted_price_eur,
    f.lower_price_eur,
    f.upper_price_eur,
    f.predicted_volume,
    f.predicted_volatility_7d,
    f.actual_price_eur,
    f.model_mae,
    f.model_rmse,
    f.model_mape,
    f.train_start_date,
    f.train_end_date,
    f.forecast_created_at
FROM gold.fact_market_forecast_daily f
JOIN gold.dim_skin ds
    ON ds.skin_key = f.skin_key
JOIN gold.dim_forecast_model fm
    ON fm.forecast_model_key = f.forecast_model_key
JOIN gold.dim_tempo run_dt
    ON run_dt.date_key = f.forecast_run_date_key
JOIN gold.dim_tempo target_dt
    ON target_dt.date_key = f.target_date_key;

DROP MATERIALIZED VIEW IF EXISTS gold.mv_skin_market_daily;

CREATE MATERIALIZED VIEW gold.mv_skin_market_daily AS
SELECT
    dt.full_date,
    dt.year,
    dt.month,
    dt.month_name,
    ds.market_hash_name,
    ds.weapon_type,
    ds.skin_name,
    ds.exterior,
    ds.is_stattrak,
    ds.is_souvenir,
    f.listings_count,
    f.sellers_count,
    f.avg_listing_price_eur,
    f.min_listing_price_eur,
    f.max_listing_price_eur,
    f.median_listing_price_eur,
    f.historical_price_eur,
    f.scm_volume,
    f.price_volatility_7d,
    f.price_change_1d_pct,
    f.price_change_7d_pct,
    f.supply_pressure_index,
    f.demand_proxy_index
FROM gold.fact_skin_market_daily f
JOIN gold.dim_tempo dt
    ON dt.date_key = f.date_key
JOIN gold.dim_skin ds
    ON ds.skin_key = f.skin_key
WITH NO DATA;

CREATE INDEX IF NOT EXISTS idx_mv_skin_market_daily_date
    ON gold.mv_skin_market_daily (full_date);

CREATE INDEX IF NOT EXISTS idx_mv_skin_market_daily_skin
    ON gold.mv_skin_market_daily (market_hash_name);
