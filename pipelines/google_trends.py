import os
import json
import hashlib
from datetime import datetime, timezone

import pandas as pd
from dotenv import load_dotenv
from serpapi import GoogleSearch
from sqlalchemy import create_engine, text

# ---------------------------------------------------------------------
# Configuração
# ---------------------------------------------------------------------
load_dotenv()

SERPAPI_KEY = os.getenv("SERPAPI_KEY")
if not SERPAPI_KEY:
    raise RuntimeError("SERPAPI_KEY não definida nas variáveis de ambiente.")

DB_USER = os.getenv("DB_USER", "cs2user")
DB_PASSWORD = os.getenv("DB_PASSWORD", "cs2pass")
DB_HOST = os.getenv("DB_HOST", "localhost")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME", "cs2skins")

# Podes alterar no .env, por exemplo:
# GOOGLE_TRENDS_TERMS="CS2 Skins,CS2 knife skins,CS2 cases,AWP Asiimov"
GOOGLE_TRENDS_TERMS = [
    term.strip()
    for term in os.getenv(
        "GOOGLE_TRENDS_TERMS",
        "CS2 Skins,CS2 knife skins,CS2 cases,AK-47 Redline,AWP Asiimov"
    ).split(",")
    if term.strip()
]

GOOGLE_TRENDS_DATE_RANGE = os.getenv("GOOGLE_TRENDS_DATE_RANGE", "2023-01-01 2024-05-31")

DATABASE_URL = (
    f"postgresql+psycopg2://{DB_USER}:{DB_PASSWORD}"
    f"@{DB_HOST}:{DB_PORT}/{DB_NAME}"
)

engine = create_engine(DATABASE_URL, pool_pre_ping=True)


# ---------------------------------------------------------------------
# Funções auxiliares
# ---------------------------------------------------------------------
def ensure_bronze_table() -> None:
    ddl = """
    CREATE SCHEMA IF NOT EXISTS bronze;

    CREATE TABLE IF NOT EXISTS bronze.google_trends (
        trend_date      DATE NOT NULL,
        search_term     TEXT NOT NULL,
        search_interest INTEGER NOT NULL,
        ingestion_time  TIMESTAMPTZ NOT NULL,
        source          TEXT NOT NULL,
        raw_payload     JSONB,
        record_hash     TEXT NOT NULL,
        PRIMARY KEY (search_term, trend_date, source)
    );

    CREATE INDEX IF NOT EXISTS idx_bronze_google_trends_date
        ON bronze.google_trends (trend_date);
    """
    with engine.begin() as conn:
        conn.execute(text(ddl))


def parse_trend_date(point: dict):
    timestamp = point.get("timestamp")
    if timestamp:
        try:
            return pd.to_datetime(int(timestamp), unit="s", utc=True).date()
        except Exception:
            pass

    date_value = point.get("date")
    if date_value is None:
        return None

    # A SerpApi pode devolver intervalos semanais como "Jan 1 – Jan 7, 2023".
    # Não dividimos datas ISO como "2023-01-01" pelo hífen.
    date_text = str(date_value).strip()
    if "–" in date_text:
        first_part = date_text.split("–")[0].strip()
    elif " - " in date_text:
        first_part = date_text.split(" - ")[0].strip()
    else:
        first_part = date_text

    parsed = pd.to_datetime(first_part, errors="coerce")
    if pd.isna(parsed):
        parsed = pd.to_datetime(date_text, errors="coerce")

    if pd.isna(parsed):
        return None
    return parsed.date()


def extract_interest_value(point: dict) -> int:
    values = point.get("values", [])
    if isinstance(values, list) and values:
        value = values[0].get("extracted_value", values[0].get("value", 0))
    else:
        value = point.get("extracted_value", point.get("value", 0))

    try:
        return int(value)
    except Exception:
        return 0


def record_hash(term: str, trend_date, interest: int, raw_payload: dict) -> str:
    raw = json.dumps(
        {
            "search_term": term,
            "trend_date": str(trend_date),
            "search_interest": interest,
            "raw_payload": raw_payload,
        },
        ensure_ascii=False,
        sort_keys=True,
        default=str,
    )
    return hashlib.md5(raw.encode("utf-8")).hexdigest()


def fetch_term(term: str) -> list[dict]:
    print(f"A recolher Google Trends para: {term}")

    params = {
        "engine": "google_trends",
        "q": term,
        "dataType": "TIMESERIES",
        "date": GOOGLE_TRENDS_DATE_RANGE,
        "api_key": SERPAPI_KEY,
    }

    search = GoogleSearch(params)
    results = search.get_dict()

    iot = results.get("interest_over_time", {})
    if isinstance(iot, dict):
        timeline_data = iot.get("timeline_data", [])
    elif isinstance(iot, list):
        timeline_data = iot
    else:
        timeline_data = []

    records = []
    now_utc = datetime.now(timezone.utc)

    for point in timeline_data:
        trend_date = parse_trend_date(point)
        if trend_date is None:
            continue

        interest = extract_interest_value(point)
        interest = max(0, min(100, interest))

        records.append({
            "trend_date": trend_date,
            "search_term": term,
            "search_interest": interest,
            "ingestion_time": now_utc,
            "source": "SerpApi_Google_Trends",
            "raw_payload": json.dumps(point, ensure_ascii=False, sort_keys=True, default=str),
            "record_hash": record_hash(term, trend_date, interest, point),
        })

    return records


def upsert_records(records: list[dict]) -> None:
    if not records:
        return

    sql = """
    INSERT INTO bronze.google_trends (
        trend_date,
        search_term,
        search_interest,
        ingestion_time,
        source,
        raw_payload,
        record_hash
    )
    VALUES (
        :trend_date,
        :search_term,
        :search_interest,
        :ingestion_time,
        :source,
        CAST(:raw_payload AS jsonb),
        :record_hash
    )
    ON CONFLICT (search_term, trend_date, source) DO UPDATE SET
        search_interest = EXCLUDED.search_interest,
        ingestion_time  = EXCLUDED.ingestion_time,
        raw_payload     = EXCLUDED.raw_payload,
        record_hash     = EXCLUDED.record_hash
    WHERE bronze.google_trends.record_hash IS DISTINCT FROM EXCLUDED.record_hash;
    """

    with engine.begin() as conn:
        conn.execute(text(sql), records)


def main() -> None:
    ensure_bronze_table()

    all_records = []
    for term in GOOGLE_TRENDS_TERMS:
        term_records = fetch_term(term)
        print(f"  -> {len(term_records)} pontos temporais encontrados.")
        all_records.extend(term_records)

    upsert_records(all_records)
    print(f"Concluído. {len(all_records)} registos carregados/atualizados em bronze.google_trends.")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"Erro no processo Google Trends: {exc}")
        raise
