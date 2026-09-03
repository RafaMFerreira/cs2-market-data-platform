#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
forecast_pipeline.py

Pipeline de previsão para a Gold.

Corre apenas depois de:
python gold_pipeline.py
"""

import os
import math
import warnings
from datetime import date, timedelta

import numpy as np
import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import create_engine, text

from sklearn.ensemble import RandomForestRegressor
from sklearn.metrics import mean_absolute_error, mean_squared_error

warnings.filterwarnings("ignore")

load_dotenv()

DB_USER = os.getenv("DB_USER", "cs2user")
DB_PASSWORD = os.getenv("DB_PASSWORD", "cs2pass")
DB_HOST = os.getenv("DB_HOST", "localhost")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME", "cs2skins")

FORECAST_HORIZON_DAYS = int(os.getenv("FORECAST_HORIZON_DAYS", "7"))
MARKET_ENTITY = os.getenv("FORECAST_MARKET_ENTITY", "AUTO")
MIN_TRAINING_ROWS = int(os.getenv("MIN_TRAINING_ROWS", "45"))

engine = create_engine(
    f"postgresql+psycopg2://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}",
    pool_pre_ping=True,
)


def mape(y_true, y_pred):
    y_true = np.array(y_true, dtype=float)
    y_pred = np.array(y_pred, dtype=float)

    mask = y_true != 0
    if mask.sum() == 0:
        return None

    return float(np.mean(np.abs((y_true[mask] - y_pred[mask]) / y_true[mask])) * 100)


def rmse(y_true, y_pred):
    return float(math.sqrt(mean_squared_error(y_true, y_pred)))


def choose_market_entity():
    if MARKET_ENTITY and MARKET_ENTITY.upper() != "AUTO":
        return MARKET_ENTITY

    query = text("""
        SELECT
            ds.market_hash_name,
            count(*) AS n_days
        FROM gold.fact_skin_market_daily f
        JOIN gold.dim_skin ds
            ON ds.skin_key = f.skin_key
        WHERE f.historical_price_eur IS NOT NULL
        GROUP BY ds.market_hash_name
        ORDER BY n_days DESC
        LIMIT 1;
    """)

    result = pd.read_sql(query, engine)

    if result.empty:
        raise RuntimeError(
            "Não existem dados históricos em gold.fact_skin_market_daily. "
            "Corre primeiro o gold_pipeline.py."
        )

    chosen = result.iloc[0]["market_hash_name"]
    print(f"[Forecast] Entidade escolhida automaticamente: {chosen}")
    return chosen


def ensure_date_in_dim_tempo(conn, target_date):
    conn.execute(
        text("""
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
                to_char(CAST(:target_date AS date), 'YYYYMMDD')::integer,
                CAST(:target_date AS date),
                extract(year from CAST(:target_date AS date))::integer,
                extract(quarter from CAST(:target_date AS date))::integer,
                extract(month from CAST(:target_date AS date))::integer,
                trim(to_char(CAST(:target_date AS date), 'Month')),
                extract(week from CAST(:target_date AS date))::integer,
                extract(day from CAST(:target_date AS date))::integer,
                extract(isodow from CAST(:target_date AS date))::integer,
                trim(to_char(CAST(:target_date AS date), 'Day')),
                CASE WHEN extract(isodow from CAST(:target_date AS date)) IN (6, 7)
                    THEN true ELSE false END
            ON CONFLICT (date_key) DO NOTHING;
        """),
        {"target_date": target_date},
    )


def get_date_key(conn, target_date):
    ensure_date_in_dim_tempo(conn, target_date)

    result = conn.execute(
        text("""
            SELECT date_key
            FROM gold.dim_tempo
            WHERE full_date = CAST(:target_date AS date);
        """),
        {"target_date": target_date},
    ).fetchone()

    if result is None:
        raise RuntimeError(f"Não foi possível obter date_key para {target_date}.")

    return int(result[0])


def get_source_key(conn):
    result = conn.execute(
        text("""
            SELECT source_key
            FROM gold.dim_fonte
            WHERE source_name = 'Forecasting Pipeline';
        """)
    ).fetchone()

    if result is None:
        raise RuntimeError("Não foi possível obter source_key para Forecasting Pipeline.")

    return int(result[0])


def get_skin_key(conn, market_entity):
    result = conn.execute(
        text("""
            SELECT skin_key
            FROM gold.dim_skin
            WHERE market_hash_name = :market_entity;
        """),
        {"market_entity": market_entity},
    ).fetchone()

    if result is None:
        raise RuntimeError(f"Não encontrei {market_entity} em gold.dim_skin.")

    return int(result[0])


def get_forecast_model_key(conn):
    result = conn.execute(
        text("""
            SELECT forecast_model_key
            FROM gold.dim_forecast_model
            WHERE model_name = 'Random Forest Market Forecast v1';
        """)
    ).fetchone()

    if result is None:
        raise RuntimeError("Não foi possível obter forecast_model_key.")

    return int(result[0])


def load_market_history(market_entity):
    query = text("""
        SELECT
            dt.full_date::date AS full_date,
            fsm.historical_price_eur::float AS price_eur,
            COALESCE(fsm.scm_volume, 0)::float AS volume,
            COALESCE(fsm.demand_proxy_index, 0)::float AS search_interest
        FROM gold.fact_skin_market_daily fsm
        JOIN gold.dim_skin ds
            ON ds.skin_key = fsm.skin_key
        JOIN gold.dim_tempo dt
            ON dt.date_key = fsm.date_key
        WHERE ds.market_hash_name = :market_entity
          AND fsm.historical_price_eur IS NOT NULL
        ORDER BY dt.full_date;
    """)

    df = pd.read_sql(query, engine, params={"market_entity": market_entity})

    if df.empty:
        raise RuntimeError(
            f"Não foram encontrados dados históricos na Gold para {market_entity}."
        )

    df["full_date"] = pd.to_datetime(df["full_date"])
    return df


def build_training_dataset(market_df):
    df = market_df.copy()

    start_date = df["full_date"].min()
    end_date = df["full_date"].max()

    calendar = pd.DataFrame(
        {"full_date": pd.date_range(start=start_date, end=end_date, freq="D")}
    )

    df = calendar.merge(df, on="full_date", how="left")

    df["price_eur"] = df["price_eur"].interpolate(method="linear").ffill().bfill()
    df["volume"] = df["volume"].fillna(0)
    df["search_interest"] = df["search_interest"].interpolate(method="linear").ffill().bfill().fillna(0)

    df["day_of_week"] = df["full_date"].dt.dayofweek
    df["month"] = df["full_date"].dt.month
    df["is_weekend"] = df["day_of_week"].isin([5, 6]).astype(int)

    df["price_lag_1"] = df["price_eur"].shift(1)
    df["price_lag_2"] = df["price_eur"].shift(2)
    df["price_lag_7"] = df["price_eur"].shift(7)
    df["price_lag_14"] = df["price_eur"].shift(14)

    df["price_rolling_mean_7"] = df["price_eur"].shift(1).rolling(7).mean()
    df["price_rolling_mean_14"] = df["price_eur"].shift(1).rolling(14).mean()
    df["price_rolling_std_7"] = df["price_eur"].shift(1).rolling(7).std()
    df["price_rolling_std_14"] = df["price_eur"].shift(1).rolling(14).std()

    df["volume_lag_1"] = df["volume"].shift(1)
    df["volume_lag_7"] = df["volume"].shift(7)
    df["volume_rolling_mean_7"] = df["volume"].shift(1).rolling(7).mean()

    df["search_interest_lag_1"] = df["search_interest"].shift(1)
    df["search_interest_lag_7"] = df["search_interest"].shift(7)
    df["search_interest_rolling_mean_7"] = (
        df["search_interest"].shift(1).rolling(7).mean()
    )

    df = df.dropna().reset_index(drop=True)

    if len(df) < MIN_TRAINING_ROWS:
        raise RuntimeError(
            "Poucos dados após feature engineering. "
            f"Foram obtidas apenas {len(df)} linhas. "
            f"Mínimo configurado: {MIN_TRAINING_ROWS}."
        )

    return df


def get_feature_columns():
    return [
        "day_of_week",
        "month",
        "is_weekend",
        "price_lag_1",
        "price_lag_2",
        "price_lag_7",
        "price_lag_14",
        "price_rolling_mean_7",
        "price_rolling_mean_14",
        "price_rolling_std_7",
        "price_rolling_std_14",
        "volume_lag_1",
        "volume_lag_7",
        "volume_rolling_mean_7",
        "search_interest",
        "search_interest_lag_1",
        "search_interest_lag_7",
        "search_interest_rolling_mean_7",
    ]


def train_and_evaluate(df):
    feature_cols = get_feature_columns()

    X = df[feature_cols]
    y = df["price_eur"]

    split_idx = max(int(len(df) * 0.8), 1)

    X_train = X.iloc[:split_idx]
    y_train = y.iloc[:split_idx]
    X_test = X.iloc[split_idx:]
    y_test = y.iloc[split_idx:]

    if len(X_test) < 5:
        raise RuntimeError("Dados insuficientes para teste temporal.")

    model = RandomForestRegressor(
        n_estimators=300,
        max_depth=8,
        min_samples_leaf=3,
        random_state=42,
        n_jobs=-1,
    )

    model.fit(X_train, y_train)
    test_pred = model.predict(X_test)

    metrics = {
        "mae": float(mean_absolute_error(y_test, test_pred)),
        "rmse": rmse(y_test, test_pred),
        "mape": mape(y_test, test_pred),
    }

    print("\n[Métricas do modelo - teste temporal]")
    print(f"MAE : {metrics['mae']:.6f}")
    print(f"RMSE: {metrics['rmse']:.6f}")
    print(f"MAPE: {metrics['mape']:.6f}%")

    final_model = RandomForestRegressor(
        n_estimators=300,
        max_depth=8,
        min_samples_leaf=3,
        random_state=42,
        n_jobs=-1,
    )
    final_model.fit(X, y)

    return final_model, metrics


def build_future_feature_row(history_df, target_date, future_search_interest):
    hist = history_df.sort_values("full_date").copy()

    price = hist["price_eur"]
    volume = hist["volume"]
    search = hist["search_interest"]

    row = {
        "day_of_week": target_date.weekday(),
        "month": target_date.month,
        "is_weekend": 1 if target_date.weekday() in [5, 6] else 0,
        "price_lag_1": price.iloc[-1],
        "price_lag_2": price.iloc[-2],
        "price_lag_7": price.iloc[-7],
        "price_lag_14": price.iloc[-14],
        "price_rolling_mean_7": price.iloc[-7:].mean(),
        "price_rolling_mean_14": price.iloc[-14:].mean(),
        "price_rolling_std_7": price.iloc[-7:].std(),
        "price_rolling_std_14": price.iloc[-14:].std(),
        "volume_lag_1": volume.iloc[-1],
        "volume_lag_7": volume.iloc[-7],
        "volume_rolling_mean_7": volume.iloc[-7:].mean(),
        "search_interest": future_search_interest,
        "search_interest_lag_1": search.iloc[-1],
        "search_interest_lag_7": search.iloc[-7],
        "search_interest_rolling_mean_7": search.iloc[-7:].mean(),
    }

    return pd.DataFrame([row])[get_feature_columns()]


def generate_forecasts(model, df, metrics, horizon_days):
    history = df[["full_date", "price_eur", "volume", "search_interest"]].copy()
    history = history.sort_values("full_date").reset_index(drop=True)

    last_known_date = history["full_date"].max().date()
    last_search_interest = float(history["search_interest"].iloc[-7:].mean())
    projected_volume = float(history["volume"].iloc[-7:].mean())

    forecasts = []

    for h in range(1, horizon_days + 1):
        target_date = last_known_date + timedelta(days=h)

        X_future = build_future_feature_row(
            history_df=history,
            target_date=target_date,
            future_search_interest=last_search_interest,
        )

        predicted_price = float(model.predict(X_future)[0])

        error_band = 1.96 * metrics["rmse"]
        lower_price = max(0, predicted_price - error_band)
        upper_price = predicted_price + error_band

        temp_prices = pd.concat(
            [history["price_eur"].iloc[-6:], pd.Series([predicted_price])],
            ignore_index=True,
        )
        predicted_volatility = float(temp_prices.std())

        forecasts.append({
            "target_date": target_date,
            "horizon_days": h,
            "predicted_price_eur": predicted_price,
            "lower_price_eur": lower_price,
            "upper_price_eur": upper_price,
            "predicted_volume": projected_volume,
            "predicted_volatility_7d": predicted_volatility,
        })

        new_row = {
            "full_date": pd.to_datetime(target_date),
            "price_eur": predicted_price,
            "volume": projected_volume,
            "search_interest": last_search_interest,
        }

        history = pd.concat([history, pd.DataFrame([new_row])], ignore_index=True)

    return forecasts


def insert_forecasts(market_entity, forecasts, metrics, train_start_date, train_end_date):
    forecast_run_date = train_end_date

    with engine.begin() as conn:
        skin_key = get_skin_key(conn, market_entity)
        source_key = get_source_key(conn)
        forecast_model_key = get_forecast_model_key(conn)
        forecast_run_date_key = get_date_key(conn, forecast_run_date)

        for fc in forecasts:
            target_date_key = get_date_key(conn, fc["target_date"])

            conn.execute(
                text("""
                    INSERT INTO gold.fact_market_forecast_daily (
                        skin_key,
                        forecast_model_key,
                        source_key,
                        forecast_run_date_key,
                        target_date_key,
                        horizon_days,
                        target_variable,
                        predicted_price_eur,
                        lower_price_eur,
                        upper_price_eur,
                        predicted_volume,
                        predicted_volatility_7d,
                        actual_price_eur,
                        actual_volume,
                        abs_error_price_eur,
                        ape_price_pct,
                        model_mae,
                        model_rmse,
                        model_mape,
                        train_start_date,
                        train_end_date,
                        forecast_created_at
                    )
                    VALUES (
                        :skin_key,
                        :forecast_model_key,
                        :source_key,
                        :forecast_run_date_key,
                        :target_date_key,
                        :horizon_days,
                        'historical_price_eur',
                        :predicted_price_eur,
                        :lower_price_eur,
                        :upper_price_eur,
                        :predicted_volume,
                        :predicted_volatility_7d,
                        NULL,
                        NULL,
                        NULL,
                        NULL,
                        :model_mae,
                        :model_rmse,
                        :model_mape,
                        :train_start_date,
                        :train_end_date,
                        now()
                    )
                    ON CONFLICT (
                        skin_key,
                        forecast_model_key,
                        source_key,
                        forecast_run_date_key,
                        target_date_key,
                        horizon_days,
                        target_variable
                    )
                    DO UPDATE SET
                        predicted_price_eur = EXCLUDED.predicted_price_eur,
                        lower_price_eur = EXCLUDED.lower_price_eur,
                        upper_price_eur = EXCLUDED.upper_price_eur,
                        predicted_volume = EXCLUDED.predicted_volume,
                        predicted_volatility_7d = EXCLUDED.predicted_volatility_7d,
                        model_mae = EXCLUDED.model_mae,
                        model_rmse = EXCLUDED.model_rmse,
                        model_mape = EXCLUDED.model_mape,
                        train_start_date = EXCLUDED.train_start_date,
                        train_end_date = EXCLUDED.train_end_date,
                        forecast_created_at = now();
                """),
                {
                    "skin_key": skin_key,
                    "forecast_model_key": forecast_model_key,
                    "source_key": source_key,
                    "forecast_run_date_key": forecast_run_date_key,
                    "target_date_key": target_date_key,
                    "horizon_days": fc["horizon_days"],
                    "predicted_price_eur": fc["predicted_price_eur"],
                    "lower_price_eur": fc["lower_price_eur"],
                    "upper_price_eur": fc["upper_price_eur"],
                    "predicted_volume": fc["predicted_volume"],
                    "predicted_volatility_7d": fc["predicted_volatility_7d"],
                    "model_mae": metrics["mae"],
                    "model_rmse": metrics["rmse"],
                    "model_mape": metrics["mape"],
                    "train_start_date": train_start_date,
                    "train_end_date": train_end_date,
                },
            )


def main():
    market_entity = choose_market_entity()

    print("\n[Forecast] A carregar histórico da Gold...")
    market_df = load_market_history(market_entity)

    print(f"[Forecast] Linhas históricas carregadas: {len(market_df)}")
    df = build_training_dataset(market_df)

    print(f"[Forecast] Linhas após feature engineering: {len(df)}")
    model, metrics = train_and_evaluate(df)

    forecasts = generate_forecasts(
        model=model,
        df=df,
        metrics=metrics,
        horizon_days=FORECAST_HORIZON_DAYS,
    )

    train_start_date = df["full_date"].min().date()
    train_end_date = df["full_date"].max().date()

    insert_forecasts(
        market_entity=market_entity,
        forecasts=forecasts,
        metrics=metrics,
        train_start_date=train_start_date,
        train_end_date=train_end_date,
    )

    print("\n[Forecasts gerados]")
    for fc in forecasts:
        print(
            f"{fc['target_date']} | h={fc['horizon_days']} | "
            f"preço previsto={fc['predicted_price_eur']:.6f} "
            f"[{fc['lower_price_eur']:.6f}, {fc['upper_price_eur']:.6f}]"
        )

    print("\nForecast pipeline concluído com sucesso.")


if __name__ == "__main__":
    main()
