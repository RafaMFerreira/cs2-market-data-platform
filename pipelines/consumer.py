import os
import json
import hashlib
import logging
from datetime import datetime, timezone

from dotenv import load_dotenv
from kafka import KafkaConsumer
from sqlalchemy import create_engine, text

# ---------------------------------------------------------------------
# Configuração
# ---------------------------------------------------------------------
load_dotenv()

DB_USER = os.getenv("DB_USER", "cs2user")
DB_PASSWORD = os.getenv("DB_PASSWORD", "cs2pass")
DB_HOST = os.getenv("DB_HOST", "localhost")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME", "cs2skins")

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "cs2.market.raw")
KAFKA_GROUP_ID = os.getenv("KAFKA_GROUP_ID", "cs2-postgres-consumer")

DATABASE_URL = (
    f"postgresql+psycopg2://{DB_USER}:{DB_PASSWORD}"
    f"@{DB_HOST}:{DB_PORT}/{DB_NAME}"
)

engine = create_engine(DATABASE_URL, pool_pre_ping=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)


# ---------------------------------------------------------------------
# Preparação da Bronze
# ---------------------------------------------------------------------
def ensure_bronze_objects() -> None:
    """Cria o schema e a tabela raw da Bronze se ainda não existirem."""
    ddl = """
    CREATE SCHEMA IF NOT EXISTS bronze;

    CREATE TABLE IF NOT EXISTS bronze.raw_listings (
        listing_id          TEXT PRIMARY KEY,
        ingestion_timestamp TIMESTAMPTZ NOT NULL,
        source_system       TEXT NOT NULL DEFAULT 'CSFloat API',
        raw_json            JSONB NOT NULL,
        kafka_topic         TEXT,
        kafka_partition     INTEGER,
        kafka_offset        BIGINT,
        record_hash         TEXT NOT NULL,
        bronze_loaded_at    TIMESTAMPTZ NOT NULL DEFAULT now()
    );

    CREATE INDEX IF NOT EXISTS idx_bronze_raw_listings_ingestion
        ON bronze.raw_listings (ingestion_timestamp);

    CREATE INDEX IF NOT EXISTS idx_bronze_raw_listings_source
        ON bronze.raw_listings (source_system);
    """
    with engine.begin() as conn:
        conn.execute(text(ddl))


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def json_hash(payload: dict) -> str:
    payload_text = json.dumps(payload, ensure_ascii=False, sort_keys=True, default=str)
    return hashlib.md5(payload_text.encode("utf-8")).hexdigest()


def upsert_raw_listing(message) -> None:
    listing = message.value

    if not isinstance(listing, dict):
        logging.warning("Mensagem ignorada: payload não é um objeto JSON.")
        return

    listing_id = listing.get("id") or listing.get("listing_id")
    if listing_id is None:
        logging.warning("Mensagem ignorada: listing sem campo 'id'.")
        return

    listing_id = str(listing_id)
    ingestion_timestamp = listing.get("ingestion_timestamp") or utc_now_iso()
    source_system = listing.get("source_system") or "CSFloat API"
    raw_json_text = json.dumps(listing, ensure_ascii=False, sort_keys=True, default=str)
    record_hash = json_hash(listing)

    sql = """
    INSERT INTO bronze.raw_listings (
        listing_id,
        ingestion_timestamp,
        source_system,
        raw_json,
        kafka_topic,
        kafka_partition,
        kafka_offset,
        record_hash,
        bronze_loaded_at
    )
    VALUES (
        :listing_id,
        :ingestion_timestamp,
        :source_system,
        CAST(:raw_json AS jsonb),
        :kafka_topic,
        :kafka_partition,
        :kafka_offset,
        :record_hash,
        now()
    )
    ON CONFLICT (listing_id) DO UPDATE SET
        ingestion_timestamp = EXCLUDED.ingestion_timestamp,
        source_system       = EXCLUDED.source_system,
        raw_json            = EXCLUDED.raw_json,
        kafka_topic         = EXCLUDED.kafka_topic,
        kafka_partition     = EXCLUDED.kafka_partition,
        kafka_offset        = EXCLUDED.kafka_offset,
        record_hash         = EXCLUDED.record_hash,
        bronze_loaded_at    = now()
    WHERE bronze.raw_listings.record_hash IS DISTINCT FROM EXCLUDED.record_hash;
    """

    params = {
        "listing_id": listing_id,
        "ingestion_timestamp": ingestion_timestamp,
        "source_system": source_system,
        "raw_json": raw_json_text,
        "kafka_topic": message.topic,
        "kafka_partition": message.partition,
        "kafka_offset": message.offset,
        "record_hash": record_hash,
    }

    with engine.begin() as conn:
        conn.execute(text(sql), params)

    logging.info("Processado para Bronze: listing_id=%s", listing_id)


def run_consumer() -> None:
    ensure_bronze_objects()

    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        group_id=KAFKA_GROUP_ID,
        value_deserializer=lambda x: json.loads(x.decode("utf-8"))
    )

    logging.info("Consumer iniciado. Tópico: %s", KAFKA_TOPIC)
    logging.info("Destino: bronze.raw_listings")

    try:
        for message in consumer:
            try:
                upsert_raw_listing(message)
            except Exception as exc:
                logging.error("Erro ao processar mensagem Kafka: %s", exc, exc_info=True)
    except KeyboardInterrupt:
        logging.info("Consumer terminado pelo utilizador.")
    finally:
        consumer.close()


if __name__ == "__main__":
    run_consumer()
