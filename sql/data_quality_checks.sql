DO $$
DECLARE
    v_run_id BIGINT;
    v_metric NUMERIC;
BEGIN
    INSERT INTO audit.data_quality_run (
        pipeline_name,
        status,
        notes
    )
    VALUES (
        'manual_data_quality_checks',
        'RUNNING',
        'Checks de qualidade executados manualmente'
    )
    RETURNING run_id INTO v_run_id;

    IF to_regclass('silver.skins_mercado') IS NOT NULL THEN
        SELECT count(*)
        INTO v_metric
        FROM silver.skins_mercado
        WHERE price_eur IS NULL OR price_eur <= 0;

        INSERT INTO audit.data_quality_check_results (
            run_id, check_name, layer_name, table_name, metric_name,
            metric_value, threshold_value, status, details
        )
        VALUES (
            v_run_id,
            'Preço válido em silver.skins_mercado',
            'silver',
            'silver.skins_mercado',
            'invalid_price_count',
            v_metric,
            0,
            CASE WHEN v_metric = 0 THEN 'PASS' ELSE 'FAIL' END,
            'Conta registos com price_eur nulo, zero ou negativo.'
        );
    END IF;

    IF to_regclass('silver.historico_precos') IS NOT NULL THEN
        SELECT count(*)
        INTO v_metric
        FROM silver.historico_precos
        WHERE price_eur IS NULL OR price_eur <= 0;

        INSERT INTO audit.data_quality_check_results (
            run_id, check_name, layer_name, table_name, metric_name,
            metric_value, threshold_value, status, details
        )
        VALUES (
            v_run_id,
            'Preço válido em silver.historico_precos',
            'silver',
            'silver.historico_precos',
            'invalid_price_count',
            v_metric,
            0,
            CASE WHEN v_metric = 0 THEN 'PASS' ELSE 'FAIL' END,
            'Conta registos históricos com price_eur nulo, zero ou negativo.'
        );
    END IF;

    IF to_regclass('silver.google_trends_limpo') IS NOT NULL THEN
        SELECT count(*)
        INTO v_metric
        FROM silver.google_trends_limpo
        WHERE search_interest < 0 OR search_interest > 100 OR search_interest IS NULL;

        INSERT INTO audit.data_quality_check_results (
            run_id, check_name, layer_name, table_name, metric_name,
            metric_value, threshold_value, status, details
        )
        VALUES (
            v_run_id,
            'Google Trends no intervalo 0-100',
            'silver',
            'silver.google_trends_limpo',
            'invalid_search_interest_count',
            v_metric,
            0,
            CASE WHEN v_metric = 0 THEN 'PASS' ELSE 'FAIL' END,
            'Garante que search_interest está no intervalo permitido.'
        );
    END IF;

    IF to_regclass('gold.fact_skin_market_daily') IS NOT NULL THEN
        SELECT count(*)
        INTO v_metric
        FROM gold.fact_skin_market_daily;

        INSERT INTO audit.data_quality_check_results (
            run_id, check_name, layer_name, table_name, metric_name,
            metric_value, threshold_value, status, details
        )
        VALUES (
            v_run_id,
            'Gold fact_skin_market_daily preenchida',
            'gold',
            'gold.fact_skin_market_daily',
            'row_count',
            v_metric,
            1,
            CASE WHEN v_metric >= 1 THEN 'PASS' ELSE 'FAIL' END,
            'A tabela principal de análise deve ter pelo menos uma linha.'
        );
    END IF;

    IF to_regclass('gold.fact_skin_market_daily') IS NOT NULL
       AND to_regclass('gold.dim_skin') IS NOT NULL THEN

        SELECT count(*)
        INTO v_metric
        FROM gold.fact_skin_market_daily f
        LEFT JOIN gold.dim_skin d
            ON d.skin_key = f.skin_key
        WHERE d.skin_key IS NULL;

        INSERT INTO audit.data_quality_check_results (
            run_id, check_name, layer_name, table_name, metric_name,
            metric_value, threshold_value, status, details
        )
        VALUES (
            v_run_id,
            'Integridade referencial Skin',
            'gold',
            'gold.fact_skin_market_daily',
            'orphan_skin_keys',
            v_metric,
            0,
            CASE WHEN v_metric = 0 THEN 'PASS' ELSE 'FAIL' END,
            'Conta factos com skin_key sem correspondência na dim_skin.'
        );
    END IF;

    IF to_regclass('gold.fact_skin_market_daily') IS NOT NULL
       AND to_regclass('gold.dim_tempo') IS NOT NULL THEN

        SELECT count(*)
        INTO v_metric
        FROM gold.fact_skin_market_daily f
        LEFT JOIN gold.dim_tempo d
            ON d.date_key = f.date_key
        WHERE d.date_key IS NULL;

        INSERT INTO audit.data_quality_check_results (
            run_id, check_name, layer_name, table_name, metric_name,
            metric_value, threshold_value, status, details
        )
        VALUES (
            v_run_id,
            'Integridade referencial Tempo',
            'gold',
            'gold.fact_skin_market_daily',
            'orphan_date_keys',
            v_metric,
            0,
            CASE WHEN v_metric = 0 THEN 'PASS' ELSE 'FAIL' END,
            'Conta factos com date_key sem correspondência na dim_tempo.'
        );
    END IF;

    UPDATE audit.data_quality_run
    SET ended_at = now(),
        status = CASE
            WHEN EXISTS (
                SELECT 1
                FROM audit.data_quality_check_results
                WHERE run_id = v_run_id
                  AND status = 'FAIL'
            )
            THEN 'FAILED'
            ELSE 'SUCCESS'
        END
    WHERE run_id = v_run_id;
END $$;

SELECT
    r.run_id,
    r.pipeline_name,
    r.status AS run_status,
    c.check_name,
    c.layer_name,
    c.table_name,
    c.metric_name,
    c.metric_value,
    c.threshold_value,
    c.status AS check_status,
    c.details
FROM audit.data_quality_run r
JOIN audit.data_quality_check_results c
    ON c.run_id = r.run_id
WHERE r.run_id = (
    SELECT max(run_id)
    FROM audit.data_quality_run
)
ORDER BY c.check_result_id;
