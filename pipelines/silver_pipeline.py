import json
import hashlib
import re
from datetime import datetime

import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import create_engine, text

# ---------------------------------------------------------------------
# Configuração
# ---------------------------------------------------------------------
load_dotenv()

import os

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


# ---------------------------------------------------------------------
# Funções auxiliares
# ---------------------------------------------------------------------
def normalize_col_name(col: str) -> str:
    col = str(col).strip().lower()
    col = re.sub(r"[^a-z0-9]+", "_", col)
    col = re.sub(r"_+", "_", col).strip("_")
    return col


def get_series(df: pd.DataFrame, candidates: list[str], default=None) -> pd.Series:
    for col in candidates:
        if col in df.columns:
            return df[col]
    return pd.Series([default] * len(df), index=df.index)


def parse_json(value):
    if isinstance(value, dict):
        return value
    if value is None:
        return {}
    try:
        return json.loads(value)
    except Exception:
        return {}


def derive_wear_name(market_hash_name: str):
    if not isinstance(market_hash_name, str):
        return None
    match = re.search(r"\(([^)]*)\)", market_hash_name)
    return match.group(1) if match else None


def make_hash(row: pd.Series, cols: list[str]) -> str:
    raw = "|".join([str(row.get(c, "")) for c in cols])
    return hashlib.md5(raw.encode("utf-8")).hexdigest()


def ensure_silver_objects() -> None:
    ddl = """
    CREATE SCHEMA IF NOT EXISTS silver;

    CREATE TABLE IF NOT EXISTS silver.skins_mercado (
        listing_id          TEXT PRIMARY KEY,
        market_hash_name    TEXT NOT NULL,
        price_eur           NUMERIC(18,4) NOT NULL,
        data_recolha        TIMESTAMP NOT NULL,
        float_value         NUMERIC(10,8),
        paint_seed          INTEGER,
        paint_index         INTEGER,
        wear_name           TEXT,
        rarity              TEXT,
        seller_id           TEXT,
        seller_name         TEXT,
        source_system       TEXT,
        ingestion_timestamp TIMESTAMPTZ,
        record_hash         TEXT NOT NULL,
        silver_loaded_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
        CONSTRAINT chk_silver_skins_price_positive CHECK (price_eur > 0)
    );

    CREATE INDEX IF NOT EXISTS idx_silver_skins_market_date
        ON silver.skins_mercado (market_hash_name, data_recolha);

    CREATE INDEX IF NOT EXISTS idx_silver_skins_seller
        ON silver.skins_mercado (seller_id);

    CREATE TABLE IF NOT EXISTS silver.historico_precos (
        historical_id       BIGSERIAL PRIMARY KEY,
        market_hash_name    TEXT NOT NULL,
        price_eur           NUMERIC(18,4) NOT NULL,
        scm_volume          INTEGER,
        data_recolha        DATE NOT NULL,
        origem              TEXT NOT NULL DEFAULT 'historico_kaggle',
        source_system       TEXT,
        source_file         TEXT,
        source_row_number   BIGINT,
        record_hash         TEXT NOT NULL UNIQUE,
        silver_loaded_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
        CONSTRAINT chk_silver_hist_price_positive CHECK (price_eur > 0)
    );

    CREATE INDEX IF NOT EXISTS idx_silver_hist_market_date
        ON silver.historico_precos (market_hash_name, data_recolha);

    CREATE TABLE IF NOT EXISTS silver.google_trends_limpo (
        trend_id            BIGSERIAL PRIMARY KEY,
        trend_date          DATE NOT NULL,
        search_term         TEXT NOT NULL,
        search_interest     INTEGER NOT NULL,
        ingestion_time      TIMESTAMPTZ,
        source              TEXT NOT NULL,
        record_hash         TEXT NOT NULL,
        silver_loaded_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
        CONSTRAINT uq_silver_trends UNIQUE (search_term, trend_date, source),
        CONSTRAINT chk_silver_trends_interest CHECK (search_interest BETWEEN 0 AND 100)
    );

    CREATE INDEX IF NOT EXISTS idx_silver_trends_date
        ON silver.google_trends_limpo (trend_date);
    """
    with engine.begin() as conn:
        conn.execute(text(ddl))


# ---------------------------------------------------------------------
# Bronze -> Silver: Streaming CSFloat
# ---------------------------------------------------------------------
def processar_streaming() -> None:
    print("Processando Streaming CSFloat: bronze.raw_listings -> silver.skins_mercado...")

    try:
        df_raw = pd.read_sql(
            """
            SELECT
                listing_id AS bronze_listing_id,
                ingestion_timestamp AS bronze_ingestion_timestamp,
                source_system AS bronze_source_system,
                raw_json
            FROM bronze.raw_listings;
            """,
            engine,
        )
    except Exception as exc:
        print(f"  AVISO: não foi possível ler bronze.raw_listings: {exc}")
        return

    if df_raw.empty:
        print("  Sem dados em bronze.raw_listings.")
        return

    parsed = df_raw["raw_json"].apply(parse_json)
    df = pd.json_normalize(parsed)

    out = pd.DataFrame(index=df.index)
    out["listing_id"] = get_series(df, ["id", "listing_id"]).fillna(df_raw["bronze_listing_id"])
    out["market_hash_name"] = get_series(df, ["item.market_hash_name", "market_hash_name"])

    raw_price = pd.to_numeric(get_series(df, ["price", "price_eur"]), errors="coerce")
    # Na CSFloat o preço costuma vir em cêntimos. Se já vier em euros, ajusta aqui.
    out["price_eur"] = raw_price / 100

    ingestion_ts = get_series(df, ["ingestion_timestamp"]).fillna(df_raw["bronze_ingestion_timestamp"])
    out["ingestion_timestamp"] = pd.to_datetime(ingestion_ts, errors="coerce", utc=True)
    out["data_recolha"] = out["ingestion_timestamp"].dt.tz_convert(None)
    out["data_recolha"] = out["data_recolha"].fillna(pd.Timestamp(datetime.now()))

    out["float_value"] = pd.to_numeric(
        get_series(df, ["item.float_value", "item.float", "float_value"]),
        errors="coerce",
    )
    out["paint_seed"] = pd.to_numeric(
        get_series(df, ["item.paint_seed", "paint_seed"]),
        errors="coerce",
    ).astype("Int64")
    out["paint_index"] = pd.to_numeric(
        get_series(df, ["item.paint_index", "paint_index"]),
        errors="coerce",
    ).astype("Int64")

    out["wear_name"] = get_series(df, ["item.wear_name", "wear_name"])
    out["wear_name"] = out["wear_name"].fillna(out["market_hash_name"].apply(derive_wear_name))

    out["rarity"] = get_series(df, ["item.rarity", "item.rarity_name", "rarity", "item.type"])
    out["seller_id"] = get_series(
        df,
        [
            "seller.steam_id",
            "seller.steamid",
            "seller.id",
            "seller.obfuscated_id",
            "seller_id",
        ],
    )
    out["seller_name"] = get_series(
        df,
        ["seller.username", "seller.name", "seller.steam_name", "seller_name"],
    )
    out["source_system"] = get_series(df, ["source_system"], "CSFloat API").fillna(
        df_raw["bronze_source_system"]
    )

    before = len(out)
    out = out[out["listing_id"].notna()]
    out = out[out["market_hash_name"].notna()]
    out = out[out["price_eur"].notna()]
    out = out[out["price_eur"] > 0]
    out = out.drop_duplicates(subset=["listing_id"], keep="last")
    after = len(out)
    print(f"  Registos válidos: {after}/{before}")

    if out.empty:
        return

    hash_cols = [
        "listing_id",
        "market_hash_name",
        "price_eur",
        "data_recolha",
        "float_value",
        "paint_seed",
        "paint_index",
        "rarity",
        "seller_id",
        "seller_name",
    ]
    out["record_hash"] = out.apply(lambda row: make_hash(row, hash_cols), axis=1)

    staging = "_stg_skins_mercado"
    out.to_sql(staging, engine, schema="silver", if_exists="replace", index=False, method="multi", chunksize=5000)

    upsert_sql = f"""
    INSERT INTO silver.skins_mercado (
        listing_id,
        market_hash_name,
        price_eur,
        data_recolha,
        float_value,
        paint_seed,
        paint_index,
        wear_name,
        rarity,
        seller_id,
        seller_name,
        source_system,
        ingestion_timestamp,
        record_hash,
        silver_loaded_at
    )
    SELECT
        listing_id::text,
        market_hash_name::text,
        price_eur::numeric(18,4),
        data_recolha::timestamp,
        float_value::numeric(10,8),
        paint_seed::integer,
        paint_index::integer,
        wear_name::text,
        rarity::text,
        seller_id::text,
        seller_name::text,
        source_system::text,
        ingestion_timestamp::timestamptz,
        record_hash::text,
        now()
    FROM silver.{staging}
    ON CONFLICT (listing_id) DO UPDATE SET
        market_hash_name     = EXCLUDED.market_hash_name,
        price_eur            = EXCLUDED.price_eur,
        data_recolha         = EXCLUDED.data_recolha,
        float_value          = EXCLUDED.float_value,
        paint_seed           = EXCLUDED.paint_seed,
        paint_index          = EXCLUDED.paint_index,
        wear_name            = EXCLUDED.wear_name,
        rarity               = EXCLUDED.rarity,
        seller_id            = EXCLUDED.seller_id,
        seller_name          = EXCLUDED.seller_name,
        source_system        = EXCLUDED.source_system,
        ingestion_timestamp  = EXCLUDED.ingestion_timestamp,
        record_hash          = EXCLUDED.record_hash,
        silver_loaded_at     = now()
    WHERE silver.skins_mercado.record_hash IS DISTINCT FROM EXCLUDED.record_hash;
    DROP TABLE IF EXISTS silver.{staging};
    """

    with engine.begin() as conn:
        conn.execute(text(upsert_sql))

    print("  silver.skins_mercado atualizado.")


# ---------------------------------------------------------------------
# Bronze -> Silver: Histórico Kaggle
# ---------------------------------------------------------------------
def processar_historico() -> None:
    print("Processando Histórico Kaggle: bronze.historical_skins_csv -> silver.historico_precos...")

    try:
        df = pd.read_sql("SELECT * FROM bronze.historical_skins_csv;", engine)
    except Exception as exc:
        print(f"  AVISO: não foi possível ler bronze.historical_skins_csv: {exc}")
        return

    if df.empty:
        print("  Sem dados em bronze.historical_skins_csv.")
        return

    df.columns = [normalize_col_name(c) for c in df.columns]

    if "market_hash_name" not in df.columns:
        df["market_hash_name"] = "UNKNOWN_HISTORICAL_MARKET"

    if "scm_volume" not in df.columns:
        df["scm_volume"] = pd.NA

    if "source_system" not in df.columns:
        df["source_system"] = "Kaggle Historical CSV"

    if "source_file" not in df.columns:
        df["source_file"] = None

    if "source_row_number" not in df.columns:
        df["source_row_number"] = range(1, len(df) + 1)

    if "row_hash" in df.columns:
        df["record_hash"] = df["row_hash"]

    required = ["price_eur", "data_recolha"]
    missing = [col for col in required if col not in df.columns]
    if missing:
        print(f"  ERRO: histórico sem colunas obrigatórias {missing}.")
        return

    out = pd.DataFrame()
    out["market_hash_name"] = df["market_hash_name"].fillna("UNKNOWN_HISTORICAL_MARKET")
    out["price_eur"] = pd.to_numeric(df["price_eur"], errors="coerce")
    out["scm_volume"] = pd.to_numeric(df["scm_volume"], errors="coerce").astype("Int64")
    out["data_recolha"] = pd.to_datetime(df["data_recolha"], errors="coerce").dt.date
    out["origem"] = "historico_kaggle"
    out["source_system"] = df["source_system"]
    out["source_file"] = df["source_file"]
    out["source_row_number"] = pd.to_numeric(df["source_row_number"], errors="coerce").astype("Int64")

    before = len(out)
    out = out[out["price_eur"].notna()]
    out = out[out["price_eur"] > 0]
    out = out[out["data_recolha"].notna()]
    after = len(out)
    print(f"  Registos válidos: {after}/{before}")

    if out.empty:
        return

    if "record_hash" in df.columns:
        out["record_hash"] = df.loc[out.index, "record_hash"]
    else:
        hash_cols = ["market_hash_name", "data_recolha", "price_eur", "scm_volume", "source_row_number"]
        out["record_hash"] = out.apply(lambda row: make_hash(row, hash_cols), axis=1)

    out = out.drop_duplicates(subset=["record_hash"], keep="last")

    staging = "_stg_historico_precos"
    out.to_sql(staging, engine, schema="silver", if_exists="replace", index=False, method="multi", chunksize=5000)

    upsert_sql = f"""
    INSERT INTO silver.historico_precos (
        market_hash_name,
        price_eur,
        scm_volume,
        data_recolha,
        origem,
        source_system,
        source_file,
        source_row_number,
        record_hash,
        silver_loaded_at
    )
    SELECT
        market_hash_name::text,
        price_eur::numeric(18,4),
        scm_volume::integer,
        data_recolha::date,
        origem::text,
        source_system::text,
        source_file::text,
        source_row_number::bigint,
        record_hash::text,
        now()
    FROM silver.{staging}
    ON CONFLICT (record_hash) DO UPDATE SET
        market_hash_name   = EXCLUDED.market_hash_name,
        price_eur          = EXCLUDED.price_eur,
        scm_volume         = EXCLUDED.scm_volume,
        data_recolha       = EXCLUDED.data_recolha,
        origem             = EXCLUDED.origem,
        source_system      = EXCLUDED.source_system,
        source_file        = EXCLUDED.source_file,
        source_row_number  = EXCLUDED.source_row_number,
        silver_loaded_at   = now();
    DROP TABLE IF EXISTS silver.{staging};
    """

    with engine.begin() as conn:
        conn.execute(text(upsert_sql))

    print("  silver.historico_precos atualizado.")


# ---------------------------------------------------------------------
# Bronze -> Silver: Google Trends
# ---------------------------------------------------------------------
def processar_trends() -> None:
    print("Processando Google Trends: bronze.google_trends -> silver.google_trends_limpo...")

    try:
        df = pd.read_sql("SELECT * FROM bronze.google_trends;", engine)
    except Exception as exc:
        print(f"  AVISO: não foi possível ler bronze.google_trends: {exc}")
        return

    if df.empty:
        print("  Sem dados em bronze.google_trends.")
        return

    df.columns = [normalize_col_name(c) for c in df.columns]

    if "trend_date" not in df.columns and "date" in df.columns:
        df = df.rename(columns={"date": "trend_date"})

    if "source" not in df.columns:
        df["source"] = "SerpApi_Google_Trends"

    required = ["trend_date", "search_term", "search_interest"]
    missing = [col for col in required if col not in df.columns]
    if missing:
        print(f"  ERRO: trends sem colunas obrigatórias {missing}.")
        return

    out = pd.DataFrame()
    out["trend_date"] = pd.to_datetime(df["trend_date"], errors="coerce").dt.date
    out["search_term"] = df["search_term"].astype(str)
    out["search_interest"] = pd.to_numeric(df["search_interest"], errors="coerce").fillna(0).astype(int)
    out["search_interest"] = out["search_interest"].clip(lower=0, upper=100)
    out["ingestion_time"] = pd.to_datetime(df.get("ingestion_time"), errors="coerce", utc=True)
    out["source"] = df["source"].astype(str)

    before = len(out)
    out = out[out["trend_date"].notna()]
    out = out[out["search_term"].notna()]
    after = len(out)
    print(f"  Registos válidos: {after}/{before}")

    if out.empty:
        return

    if "record_hash" in df.columns:
        out["record_hash"] = df.loc[out.index, "record_hash"]
    else:
        hash_cols = ["trend_date", "search_term", "search_interest", "source"]
        out["record_hash"] = out.apply(lambda row: make_hash(row, hash_cols), axis=1)

    out = out.drop_duplicates(subset=["search_term", "trend_date", "source"], keep="last")

    staging = "_stg_google_trends_limpo"
    out.to_sql(staging, engine, schema="silver", if_exists="replace", index=False, method="multi", chunksize=5000)

    upsert_sql = f"""
    INSERT INTO silver.google_trends_limpo (
        trend_date,
        search_term,
        search_interest,
        ingestion_time,
        source,
        record_hash,
        silver_loaded_at
    )
    SELECT
        trend_date::date,
        search_term::text,
        search_interest::integer,
        ingestion_time::timestamptz,
        source::text,
        record_hash::text,
        now()
    FROM silver.{staging}
    ON CONFLICT (search_term, trend_date, source) DO UPDATE SET
        search_interest  = EXCLUDED.search_interest,
        ingestion_time   = EXCLUDED.ingestion_time,
        record_hash      = EXCLUDED.record_hash,
        silver_loaded_at = now()
    WHERE silver.google_trends_limpo.record_hash IS DISTINCT FROM EXCLUDED.record_hash;
    DROP TABLE IF EXISTS silver.{staging};
    """

    with engine.begin() as conn:
        conn.execute(text(upsert_sql))

    print("  silver.google_trends_limpo atualizado.")


# ---------------------------------------------------------------------
# Execução
# ---------------------------------------------------------------------
def main() -> None:
    print("A iniciar processamento Bronze -> Silver...")
    ensure_silver_objects()
    processar_streaming()
    processar_historico()
    processar_trends()
    print("Silver concluída com sucesso.")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"Erro ao processar Silver: {exc}")
        raise
