#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
gold_pipeline.py

Pipeline Silver -> Gold para o projeto CS2 Skins/CDGE.

Corre depois de:
psql -h localhost -U cs2user -d cs2skins -f gold_schema_complete_with_forecast.sql
"""

import os
import sys
import traceback
from dotenv import load_dotenv
from sqlalchemy import create_engine, text

load_dotenv()

DB_USER = os.getenv("DB_USER", "cs2user")
DB_PASSWORD = os.getenv("DB_PASSWORD", "cs2pass")
DB_HOST = os.getenv("DB_HOST", "localhost")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME", "cs2skins")

DATABASE_URL = (
    f"postgresql+psycopg2://{DB_USER}:{DB_PASSWORD}"
    f"@{DB_HOST}:{DB_PORT}/{DB_NAME}"
)

engine = create_engine(DATABASE_URL, pool_pre_ping=True)


def execute_step(step_name: str, sql: str) -> None:
    print(f"\n[Gold] {step_name}...")
    with engine.begin() as conn:
        conn.execute(text(sql))
    print(f"[OK] {step_name}")


def scalar_query(sql: str):
    with engine.begin() as conn:
        return conn.execute(text(sql)).scalar()


def start_log() -> int | None:
    try:
        with engine.begin() as conn:
            run_id = conn.execute(text("""
                INSERT INTO gold.etl_run_log (
                    pipeline_name,
                    source_schema,
                    target_schema,
                    started_at,
                    status
                )
                VALUES (
                    'gold_pipeline',
                    'silver',
                    'gold',
                    now(),
                    'RUNNING'
                )
                RETURNING run_id;
            """)).scalar_one()
        return run_id
    except Exception:
        return None


def finish_log(run_id: int | None, status: str, error_message: str | None = None) -> None:
    if run_id is None:
        return

    with engine.begin() as conn:
        conn.execute(text("""
            UPDATE gold.etl_run_log
            SET ended_at = now(),
                status = :status,
                error_message = :error_message
            WHERE run_id = :run_id;
        """), {
            "run_id": run_id,
            "status": status,
            "error_message": error_message,
        })


CHECK_REQUIRED_TABLES = """
DO $$
BEGIN
    IF to_regclass('silver.skins_mercado') IS NULL THEN
        RAISE EXCEPTION 'Tabela obrigatória em falta: silver.skins_mercado';
    END IF;

    IF to_regclass('silver.historico_precos') IS NULL THEN
        RAISE EXCEPTION 'Tabela obrigatória em falta: silver.historico_precos';
    END IF;

    IF to_regclass('silver.google_trends_limpo') IS NULL THEN
        RAISE NOTICE 'Tabela silver.google_trends_limpo não existe. O pipeline continua sem Google Trends.';
    END IF;
END $$;
"""

LOAD_DIM_TEMPO = """
WITH all_dates AS (
    SELECT data_recolha::date AS full_date
    FROM silver.skins_mercado
    WHERE data_recolha IS NOT NULL

    UNION

    SELECT data_recolha::date AS full_date
    FROM silver.historico_precos
    WHERE data_recolha IS NOT NULL

    UNION

    SELECT trend_date::date AS full_date
    FROM silver.google_trends_limpo
    WHERE trend_date IS NOT NULL
), bounds AS (
    SELECT
        COALESCE(min(full_date), current_date - interval '365 days')::date AS min_date,
        COALESCE(max(full_date), current_date + interval '30 days')::date AS max_date
    FROM all_dates
), calendar AS (
    SELECT generate_series(
        (SELECT min_date FROM bounds),
        (SELECT max_date FROM bounds) + interval '60 days',
        interval '1 day'
    )::date AS full_date
)
INSERT INTO gold.dim_tempo (
    date_key,
    full_date,
    year,
    quarter,
    month,
    month_name,
    week_of_year,
    day_of_month,
    day_of_week,
    day_name,
    is_weekend
)
SELECT
    to_char(full_date, 'YYYYMMDD')::integer AS date_key,
    full_date,
    extract(year from full_date)::integer AS year,
    extract(quarter from full_date)::integer AS quarter,
    extract(month from full_date)::integer AS month,
    trim(to_char(full_date, 'Month')) AS month_name,
    extract(week from full_date)::integer AS week_of_year,
    extract(day from full_date)::integer AS day_of_month,
    extract(isodow from full_date)::integer AS day_of_week,
    trim(to_char(full_date, 'Day')) AS day_name,
    CASE WHEN extract(isodow from full_date) IN (6, 7) THEN true ELSE false END AS is_weekend
FROM calendar
ON CONFLICT (date_key) DO UPDATE SET
    full_date = EXCLUDED.full_date,
    year = EXCLUDED.year,
    quarter = EXCLUDED.quarter,
    month = EXCLUDED.month,
    month_name = EXCLUDED.month_name,
    week_of_year = EXCLUDED.week_of_year,
    day_of_month = EXCLUDED.day_of_month,
    day_of_week = EXCLUDED.day_of_week,
    day_name = EXCLUDED.day_name,
    is_weekend = EXCLUDED.is_weekend;
"""

LOAD_DIM_SKIN = """
WITH src AS (
    SELECT
        market_hash_name,
        min(data_recolha) AS first_seen_at,
        max(data_recolha) AS last_seen_at,
        'silver.skins_mercado' AS record_source
    FROM silver.skins_mercado
    WHERE market_hash_name IS NOT NULL
    GROUP BY market_hash_name

    UNION ALL

    SELECT
        market_hash_name,
        min(data_recolha)::timestamp AS first_seen_at,
        max(data_recolha)::timestamp AS last_seen_at,
        'silver.historico_precos' AS record_source
    FROM silver.historico_precos
    WHERE market_hash_name IS NOT NULL
    GROUP BY market_hash_name
), grouped AS (
    SELECT
        market_hash_name,
        min(first_seen_at) AS first_seen_at,
        max(last_seen_at) AS last_seen_at,
        string_agg(DISTINCT record_source, ', ') AS record_source
    FROM src
    GROUP BY market_hash_name
), parsed AS (
    SELECT
        market_hash_name,
        regexp_replace(
            regexp_replace(market_hash_name, '^StatTrak™\\s+', ''),
            '^Souvenir\\s+', ''
        ) AS clean_name,
        first_seen_at,
        last_seen_at,
        record_source
    FROM grouped
)
INSERT INTO gold.dim_skin (
    market_hash_name,
    weapon_type,
    skin_name,
    exterior,
    is_stattrak,
    is_souvenir,
    first_seen_at,
    last_seen_at,
    record_source,
    updated_at
)
SELECT
    market_hash_name,
    NULLIF(trim(split_part(clean_name, '|', 1)), '') AS weapon_type,
    NULLIF(trim(regexp_replace(split_part(clean_name, '|', 2), '\\s*\\([^)]*\\)', '')), '') AS skin_name,
    NULLIF(substring(market_hash_name from '\\(([^)]*)\\)'), '') AS exterior,
    market_hash_name ILIKE '%StatTrak%' AS is_stattrak,
    market_hash_name ILIKE '%Souvenir%' AS is_souvenir,
    first_seen_at,
    last_seen_at,
    record_source,
    now()
FROM parsed
ON CONFLICT (market_hash_name) DO UPDATE SET
    weapon_type   = EXCLUDED.weapon_type,
    skin_name     = EXCLUDED.skin_name,
    exterior      = EXCLUDED.exterior,
    is_stattrak   = EXCLUDED.is_stattrak,
    is_souvenir   = EXCLUDED.is_souvenir,
    first_seen_at = LEAST(gold.dim_skin.first_seen_at, EXCLUDED.first_seen_at),
    last_seen_at  = GREATEST(gold.dim_skin.last_seen_at, EXCLUDED.last_seen_at),
    record_source = EXCLUDED.record_source,
    updated_at    = now();
"""

LOAD_DIM_RARIDADE = """
INSERT INTO gold.dim_raridade (rarity_name, rarity_color, rarity_rank)
SELECT DISTINCT
    COALESCE(NULLIF(trim(rarity), ''), 'Unknown') AS rarity_name,
    NULL AS rarity_color,
    CASE COALESCE(NULLIF(trim(rarity), ''), 'Unknown')
        WHEN 'Consumer Grade' THEN 1
        WHEN 'Industrial Grade' THEN 2
        WHEN 'Mil-Spec' THEN 3
        WHEN 'Restricted' THEN 4
        WHEN 'Classified' THEN 5
        WHEN 'Covert' THEN 6
        WHEN 'Contraband' THEN 7
        ELSE 999
    END AS rarity_rank
FROM silver.skins_mercado
ON CONFLICT (rarity_name) DO UPDATE SET
    rarity_rank = EXCLUDED.rarity_rank,
    rarity_color = EXCLUDED.rarity_color;
"""

LOAD_DIM_VENDEDOR = """
WITH src AS (
    SELECT
        COALESCE(
            NULLIF(trim(seller_id), ''),
            'seller_name:' || md5(COALESCE(NULLIF(trim(seller_name), ''), 'unknown'))
        ) AS seller_external_id,
        NULLIF(trim(seller_name), '') AS seller_name,
        min(data_recolha) AS first_seen_at,
        max(data_recolha) AS last_seen_at
    FROM silver.skins_mercado
    WHERE seller_id IS NOT NULL OR seller_name IS NOT NULL
    GROUP BY
        COALESCE(
            NULLIF(trim(seller_id), ''),
            'seller_name:' || md5(COALESCE(NULLIF(trim(seller_name), ''), 'unknown'))
        ),
        NULLIF(trim(seller_name), '')
)
INSERT INTO gold.dim_vendedor (
    seller_external_id,
    seller_name,
    first_seen_at,
    last_seen_at,
    record_source,
    updated_at
)
SELECT
    seller_external_id,
    seller_name,
    first_seen_at,
    last_seen_at,
    'silver.skins_mercado',
    now()
FROM src
ON CONFLICT (seller_external_id) DO UPDATE SET
    seller_name   = COALESCE(EXCLUDED.seller_name, gold.dim_vendedor.seller_name),
    first_seen_at = LEAST(gold.dim_vendedor.first_seen_at, EXCLUDED.first_seen_at),
    last_seen_at  = GREATEST(gold.dim_vendedor.last_seen_at, EXCLUDED.last_seen_at),
    updated_at    = now();
"""

LOAD_DIM_SEARCH_TERM = """
INSERT INTO gold.dim_search_term (search_term, category)
SELECT DISTINCT
    search_term,
    CASE
        WHEN search_term ILIKE '%case%' THEN 'case'
        WHEN search_term ILIKE '%knife%' THEN 'knife'
        WHEN search_term ILIKE '%skin%' THEN 'market'
        ELSE 'general_market'
    END AS category
FROM silver.google_trends_limpo
WHERE search_term IS NOT NULL
ON CONFLICT (search_term) DO UPDATE SET
    category = EXCLUDED.category;
"""

LOAD_FACT_LISTING = """
INSERT INTO gold.fact_listing_snapshot (
    listing_id,
    skin_key,
    seller_key,
    rarity_key,
    source_key,
    date_key,
    listed_at,
    price_eur,
    float_value,
    paint_seed,
    paint_index,
    wear_name,
    source_record_id,
    record_hash,
    gold_loaded_at
)
SELECT
    sm.listing_id,
    ds.skin_key,
    dv.seller_key,
    dr.rarity_key,
    df.source_key,
    dt.date_key,
    sm.data_recolha AS listed_at,
    sm.price_eur,
    sm.float_value,
    sm.paint_seed,
    sm.paint_index,
    sm.wear_name,
    sm.listing_id AS source_record_id,
    sm.record_hash,
    now()
FROM silver.skins_mercado sm
JOIN gold.dim_skin ds
    ON ds.market_hash_name = sm.market_hash_name
JOIN gold.dim_fonte df
    ON df.source_name = 'CSFloat API'
JOIN gold.dim_tempo dt
    ON dt.full_date = sm.data_recolha::date
LEFT JOIN gold.dim_raridade dr
    ON dr.rarity_name = COALESCE(NULLIF(trim(sm.rarity), ''), 'Unknown')
LEFT JOIN gold.dim_vendedor dv
    ON dv.seller_external_id = COALESCE(
        NULLIF(trim(sm.seller_id), ''),
        CASE
            WHEN sm.seller_name IS NOT NULL
            THEN 'seller_name:' || md5(COALESCE(NULLIF(trim(sm.seller_name), ''), 'unknown'))
            ELSE NULL
        END
    )
WHERE sm.price_eur > 0
  AND sm.listing_id IS NOT NULL
  AND sm.market_hash_name IS NOT NULL
ON CONFLICT (listing_id) DO UPDATE SET
    skin_key         = EXCLUDED.skin_key,
    seller_key       = EXCLUDED.seller_key,
    rarity_key       = EXCLUDED.rarity_key,
    source_key       = EXCLUDED.source_key,
    date_key         = EXCLUDED.date_key,
    listed_at        = EXCLUDED.listed_at,
    price_eur        = EXCLUDED.price_eur,
    float_value      = EXCLUDED.float_value,
    paint_seed       = EXCLUDED.paint_seed,
    paint_index      = EXCLUDED.paint_index,
    wear_name        = EXCLUDED.wear_name,
    source_record_id = EXCLUDED.source_record_id,
    record_hash      = EXCLUDED.record_hash,
    gold_loaded_at   = now()
WHERE gold.fact_listing_snapshot.record_hash IS DISTINCT FROM EXCLUDED.record_hash;
"""

LOAD_FACT_PRICE_HISTORY = """
WITH daily AS (
    SELECT
        hp.market_hash_name,
        hp.data_recolha::date AS data_recolha,
        avg(hp.price_eur) AS avg_price_eur,
        min(hp.price_eur) AS min_price_eur,
        max(hp.price_eur) AS max_price_eur,
        avg(hp.price_eur) AS close_price_eur,
        sum(COALESCE(hp.scm_volume, 0))::integer AS scm_volume,
        count(*)::integer AS source_record_count,
        md5(string_agg(
            COALESCE(hp.record_hash, md5(hp.market_hash_name || hp.data_recolha::text || hp.price_eur::text)),
            '|' ORDER BY COALESCE(hp.record_hash, hp.price_eur::text)
        )) AS record_hash
    FROM silver.historico_precos hp
    WHERE hp.market_hash_name IS NOT NULL
      AND hp.price_eur > 0
      AND hp.data_recolha IS NOT NULL
    GROUP BY hp.market_hash_name, hp.data_recolha::date
)
INSERT INTO gold.fact_price_history_daily (
    skin_key,
    date_key,
    source_key,
    avg_price_eur,
    min_price_eur,
    max_price_eur,
    close_price_eur,
    scm_volume,
    source_record_count,
    record_hash,
    gold_loaded_at
)
SELECT
    ds.skin_key,
    dt.date_key,
    df.source_key,
    d.avg_price_eur,
    d.min_price_eur,
    d.max_price_eur,
    d.close_price_eur,
    d.scm_volume,
    d.source_record_count,
    d.record_hash,
    now()
FROM daily d
JOIN gold.dim_skin ds
    ON ds.market_hash_name = d.market_hash_name
JOIN gold.dim_tempo dt
    ON dt.full_date = d.data_recolha
JOIN gold.dim_fonte df
    ON df.source_name = 'Kaggle Historical CSV'
ON CONFLICT (skin_key, date_key, source_key) DO UPDATE SET
    avg_price_eur       = EXCLUDED.avg_price_eur,
    min_price_eur       = EXCLUDED.min_price_eur,
    max_price_eur       = EXCLUDED.max_price_eur,
    close_price_eur     = EXCLUDED.close_price_eur,
    scm_volume          = EXCLUDED.scm_volume,
    source_record_count = EXCLUDED.source_record_count,
    record_hash         = EXCLUDED.record_hash,
    gold_loaded_at      = now()
WHERE gold.fact_price_history_daily.record_hash IS DISTINCT FROM EXCLUDED.record_hash;
"""

LOAD_FACT_TRENDS = """
INSERT INTO gold.fact_search_trends_daily (
    search_term_key,
    date_key,
    source_key,
    search_interest,
    ingestion_time,
    record_hash,
    gold_loaded_at
)
SELECT
    dst.search_term_key,
    dt.date_key,
    df.source_key,
    GREATEST(0, LEAST(100, gt.search_interest)) AS search_interest,
    gt.ingestion_time,
    gt.record_hash,
    now()
FROM silver.google_trends_limpo gt
JOIN gold.dim_search_term dst
    ON dst.search_term = gt.search_term
JOIN gold.dim_tempo dt
    ON dt.full_date = gt.trend_date::date
JOIN gold.dim_fonte df
    ON df.source_name = 'SerpApi Google Trends'
WHERE gt.search_term IS NOT NULL
  AND gt.trend_date IS NOT NULL
ON CONFLICT (search_term_key, date_key, source_key) DO UPDATE SET
    search_interest = EXCLUDED.search_interest,
    ingestion_time  = EXCLUDED.ingestion_time,
    record_hash     = EXCLUDED.record_hash,
    gold_loaded_at  = now()
WHERE gold.fact_search_trends_daily.record_hash IS DISTINCT FROM EXCLUDED.record_hash;
"""

LOAD_FACT_SKIN_MARKET_DAILY = """
WITH listing_daily AS (
    SELECT
        skin_key,
        date_key,
        count(*)::integer AS listings_count,
        count(DISTINCT seller_key)::integer AS sellers_count,
        avg(price_eur) AS avg_listing_price_eur,
        min(price_eur) AS min_listing_price_eur,
        max(price_eur) AS max_listing_price_eur,
        percentile_cont(0.5) WITHIN GROUP (ORDER BY price_eur) AS median_listing_price_eur
    FROM gold.fact_listing_snapshot
    GROUP BY skin_key, date_key
), price_daily AS (
    SELECT
        skin_key,
        date_key,
        avg(close_price_eur) AS historical_price_eur,
        sum(COALESCE(scm_volume, 0))::integer AS scm_volume
    FROM gold.fact_price_history_daily
    GROUP BY skin_key, date_key
), trend_daily AS (
    SELECT
        date_key,
        avg(search_interest)::numeric AS demand_proxy_index
    FROM gold.fact_search_trends_daily
    GROUP BY date_key
), combined AS (
    SELECT
        COALESCE(l.skin_key, p.skin_key) AS skin_key,
        COALESCE(l.date_key, p.date_key) AS date_key,
        COALESCE(l.listings_count, 0) AS listings_count,
        COALESCE(l.sellers_count, 0) AS sellers_count,
        l.avg_listing_price_eur,
        l.min_listing_price_eur,
        l.max_listing_price_eur,
        l.median_listing_price_eur,
        p.historical_price_eur,
        p.scm_volume,
        COALESCE(l.avg_listing_price_eur, p.historical_price_eur) AS reference_price,
        COALESCE(t.demand_proxy_index, 0) AS demand_proxy_index
    FROM listing_daily l
    FULL OUTER JOIN price_daily p
        ON p.skin_key = l.skin_key
       AND p.date_key = l.date_key
    LEFT JOIN trend_daily t
        ON t.date_key = COALESCE(l.date_key, p.date_key)
), calc AS (
    SELECT
        c.*,
        stddev(reference_price) OVER (
            PARTITION BY skin_key
            ORDER BY date_key
            ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
        ) AS price_volatility_7d,
        lag(reference_price, 1) OVER (
            PARTITION BY skin_key
            ORDER BY date_key
        ) AS prev_1d_price,
        lag(reference_price, 7) OVER (
            PARTITION BY skin_key
            ORDER BY date_key
        ) AS prev_7d_price,
        avg(NULLIF(listings_count, 0)) OVER (
            PARTITION BY skin_key
            ORDER BY date_key
            ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
        ) AS avg_listings_7d
    FROM combined c
)
INSERT INTO gold.fact_skin_market_daily (
    skin_key,
    date_key,
    listings_count,
    sellers_count,
    avg_listing_price_eur,
    min_listing_price_eur,
    max_listing_price_eur,
    median_listing_price_eur,
    historical_price_eur,
    scm_volume,
    price_volatility_7d,
    price_change_1d_pct,
    price_change_7d_pct,
    supply_pressure_index,
    demand_proxy_index,
    gold_loaded_at
)
SELECT
    skin_key,
    date_key,
    listings_count,
    sellers_count,
    avg_listing_price_eur,
    min_listing_price_eur,
    max_listing_price_eur,
    median_listing_price_eur,
    historical_price_eur,
    scm_volume,
    price_volatility_7d,
    CASE
        WHEN prev_1d_price IS NULL OR prev_1d_price = 0 OR reference_price IS NULL THEN NULL
        ELSE ((reference_price - prev_1d_price) / prev_1d_price) * 100
    END AS price_change_1d_pct,
    CASE
        WHEN prev_7d_price IS NULL OR prev_7d_price = 0 OR reference_price IS NULL THEN NULL
        ELSE ((reference_price - prev_7d_price) / prev_7d_price) * 100
    END AS price_change_7d_pct,
    CASE
        WHEN avg_listings_7d IS NULL OR avg_listings_7d = 0 THEN NULL
        ELSE (listings_count::numeric / avg_listings_7d) * 100
    END AS supply_pressure_index,
    demand_proxy_index,
    now()
FROM calc
WHERE skin_key IS NOT NULL
  AND date_key IS NOT NULL
ON CONFLICT (skin_key, date_key) DO UPDATE SET
    listings_count           = EXCLUDED.listings_count,
    sellers_count            = EXCLUDED.sellers_count,
    avg_listing_price_eur    = EXCLUDED.avg_listing_price_eur,
    min_listing_price_eur    = EXCLUDED.min_listing_price_eur,
    max_listing_price_eur    = EXCLUDED.max_listing_price_eur,
    median_listing_price_eur = EXCLUDED.median_listing_price_eur,
    historical_price_eur     = EXCLUDED.historical_price_eur,
    scm_volume               = EXCLUDED.scm_volume,
    price_volatility_7d      = EXCLUDED.price_volatility_7d,
    price_change_1d_pct      = EXCLUDED.price_change_1d_pct,
    price_change_7d_pct      = EXCLUDED.price_change_7d_pct,
    supply_pressure_index    = EXCLUDED.supply_pressure_index,
    demand_proxy_index       = EXCLUDED.demand_proxy_index,
    gold_loaded_at           = now();
"""

REFRESH_MV = "REFRESH MATERIALIZED VIEW gold.mv_skin_market_daily;"


def print_counts():
    queries = {
        "gold.dim_tempo": "SELECT count(*) FROM gold.dim_tempo;",
        "gold.dim_skin": "SELECT count(*) FROM gold.dim_skin;",
        "gold.dim_fonte": "SELECT count(*) FROM gold.dim_fonte;",
        "gold.fact_listing_snapshot": "SELECT count(*) FROM gold.fact_listing_snapshot;",
        "gold.fact_price_history_daily": "SELECT count(*) FROM gold.fact_price_history_daily;",
        "gold.fact_search_trends_daily": "SELECT count(*) FROM gold.fact_search_trends_daily;",
        "gold.fact_skin_market_daily": "SELECT count(*) FROM gold.fact_skin_market_daily;",
    }

    print("\n[Resumo Gold]")
    for name, sql in queries.items():
        try:
            print(f"{name}: {scalar_query(sql)}")
        except Exception as exc:
            print(f"{name}: erro ao contar ({exc})")


def main():
    run_id = start_log()

    try:
        execute_step("Verificar tabelas Silver obrigatórias", CHECK_REQUIRED_TABLES)
        execute_step("Carregar dim_tempo", LOAD_DIM_TEMPO)
        execute_step("Carregar dim_skin", LOAD_DIM_SKIN)
        execute_step("Carregar dim_raridade", LOAD_DIM_RARIDADE)
        execute_step("Carregar dim_vendedor", LOAD_DIM_VENDEDOR)

        try:
            execute_step("Carregar dim_search_term", LOAD_DIM_SEARCH_TERM)
            execute_step("Carregar fact_search_trends_daily", LOAD_FACT_TRENDS)
        except Exception as exc:
            print(f"[AVISO] Google Trends não carregado: {exc}")

        execute_step("Carregar fact_listing_snapshot", LOAD_FACT_LISTING)
        execute_step("Carregar fact_price_history_daily", LOAD_FACT_PRICE_HISTORY)
        execute_step("Carregar fact_skin_market_daily", LOAD_FACT_SKIN_MARKET_DAILY)

        try:
            execute_step("Atualizar materialized view", REFRESH_MV)
        except Exception as exc:
            print(f"[AVISO] Não foi possível atualizar a materialized view: {exc}")

        print_counts()
        finish_log(run_id, "SUCCESS")
        print("\nPipeline Gold concluído com sucesso.")

    except Exception as exc:
        error_message = "".join(traceback.format_exception_only(type(exc), exc)).strip()
        finish_log(run_id, "FAILED", error_message)
        print("\nERRO no pipeline Gold:")
        traceback.print_exc()
        sys.exit(1)


if __name__ == "__main__":
    main()
