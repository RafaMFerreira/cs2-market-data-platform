SELECT schema_name
FROM information_schema.schemata
WHERE schema_name IN ('bronze', 'silver', 'gold', 'audit')
ORDER BY schema_name;

SELECT table_name
FROM information_schema.tables
WHERE table_schema = 'gold'
ORDER BY table_name;

SELECT 'gold.dim_tempo' AS table_name, count(*) AS row_count FROM gold.dim_tempo
UNION ALL
SELECT 'gold.dim_fonte', count(*) FROM gold.dim_fonte
UNION ALL
SELECT 'gold.dim_skin', count(*) FROM gold.dim_skin
UNION ALL
SELECT 'gold.dim_raridade', count(*) FROM gold.dim_raridade
UNION ALL
SELECT 'gold.dim_vendedor', count(*) FROM gold.dim_vendedor
UNION ALL
SELECT 'gold.dim_search_term', count(*) FROM gold.dim_search_term
UNION ALL
SELECT 'gold.fact_listing_snapshot', count(*) FROM gold.fact_listing_snapshot
UNION ALL
SELECT 'gold.fact_price_history_daily', count(*) FROM gold.fact_price_history_daily
UNION ALL
SELECT 'gold.fact_search_trends_daily', count(*) FROM gold.fact_search_trends_daily
UNION ALL
SELECT 'gold.fact_skin_market_daily', count(*) FROM gold.fact_skin_market_daily
UNION ALL
SELECT 'gold.fact_market_forecast_daily', count(*) FROM gold.fact_market_forecast_daily
ORDER BY table_name;

SELECT
    dt.full_date,
    ds.market_hash_name,
    f.listings_count,
    f.sellers_count,
    f.avg_listing_price_eur,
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
ORDER BY dt.full_date DESC
LIMIT 20;

SELECT *
FROM gold.vw_market_forecast_daily
ORDER BY forecast_created_at DESC, target_date
LIMIT 20;
