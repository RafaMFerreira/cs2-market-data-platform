#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
mlops_monitoring.py

Monitorização simples do modelo preditivo.

Regra:
- Se o MAPE mais recente for maior que MAPE_THRESHOLD, regista RETRAIN_REQUIRED.
"""

import os
from dotenv import load_dotenv
from sqlalchemy import create_engine, text

load_dotenv()

DB_USER = os.getenv("DB_USER", "cs2user")
DB_PASSWORD = os.getenv("DB_PASSWORD", "cs2pass")
DB_HOST = os.getenv("DB_HOST", "localhost")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME", "cs2skins")

MAPE_THRESHOLD = float(os.getenv("MAPE_THRESHOLD", "15"))

engine = create_engine(
    f"postgresql+psycopg2://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}",
    pool_pre_ping=True,
)


def ensure_monitoring_table():
    sql = """
    CREATE SCHEMA IF NOT EXISTS audit;

    CREATE TABLE IF NOT EXISTS audit.mlops_monitoring (
        monitoring_id   BIGSERIAL PRIMARY KEY,
        checked_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
        pipeline_name   TEXT NOT NULL,
        metric_name     TEXT NOT NULL,
        metric_value    NUMERIC(18,6),
        threshold_value NUMERIC(18,6),
        status          TEXT NOT NULL,
        recommendation  TEXT
    );
    """
    with engine.begin() as conn:
        conn.execute(text(sql))


def monitor_forecast_mape():
    sql = """
    SELECT model_mape
    FROM gold.fact_market_forecast_daily
    WHERE model_mape IS NOT NULL
    ORDER BY forecast_created_at DESC
    LIMIT 1;
    """

    with engine.begin() as conn:
        result = conn.execute(text(sql)).fetchone()

        if result is None:
            status = "NO_DATA"
            metric_value = None
            recommendation = "Ainda não existem métricas de forecasting disponíveis."
        else:
            metric_value = float(result[0])
            if metric_value > MAPE_THRESHOLD:
                status = "RETRAIN_REQUIRED"
                recommendation = "MAPE acima do limiar. Recomenda-se re-treino do modelo."
            else:
                status = "OK"
                recommendation = "Modelo dentro do limiar aceitável."

        conn.execute(
            text("""
                INSERT INTO audit.mlops_monitoring (
                    pipeline_name,
                    metric_name,
                    metric_value,
                    threshold_value,
                    status,
                    recommendation
                )
                VALUES (
                    'forecast_pipeline',
                    'MAPE',
                    :metric_value,
                    :threshold,
                    :status,
                    :recommendation
                );
            """),
            {
                "metric_value": metric_value,
                "threshold": MAPE_THRESHOLD,
                "status": status,
                "recommendation": recommendation,
            },
        )

        print(f"[MLOps] Status={status} | MAPE={metric_value} | Threshold={MAPE_THRESHOLD}")
        print(f"[MLOps] Recomendação: {recommendation}")


if __name__ == "__main__":
    ensure_monitoring_table()
    monitor_forecast_mape()
