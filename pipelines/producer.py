import os
import json
import time
from datetime import datetime, timezone
from collections import deque

import requests
from dotenv import load_dotenv
from kafka import KafkaProducer
import logging

# --------------------------------------------------------------------
# Configuração e variáveis de ambiente
# --------------------------------------------------------------------
load_dotenv()

CSFLOAT_API_KEY = os.getenv("CSFLOAT_API_KEY")
if not CSFLOAT_API_KEY:
    raise RuntimeError("CSFLOAT_API_KEY não definida nas variáveis de ambiente.")

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "cs2.market.raw")
URL = os.getenv("CSFLOAT_URL", "https://csfloat.com/api/v1/listings")

CSFLOAT_LIMIT = int(os.getenv("CSFLOAT_LIMIT", "50"))
POLL_INTERVAL = int(os.getenv("POLL_INTERVAL_SECONDS", "20"))
SEEN_MAX_SIZE = int(os.getenv("SEEN_MAX_SIZE", "1000"))

# --------------------------------------------------------------------
# Logging
# --------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)

# --------------------------------------------------------------------
# Funções auxiliares
# --------------------------------------------------------------------
def create_producer() -> KafkaProducer:
    """Cria instância do KafkaProducer com serialização em JSON."""
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )
    return producer


def run_producer():
    producer = create_producer()

    # Idempotência em memória: ids vistos recentemente
    seen_ids = set()
    seen_queue = deque()

    # Sessão HTTP reutilizável
    session = requests.Session()
    session.headers.update({
        "User-Agent": "cdge-cs2-skins-project",
        # Ajusta se a API não usar Bearer, ver documentação da CSFloat
        "Authorization": CSFLOAT_API_KEY
        # ou, se for Bearer:
        # "Authorization": f"Bearer {CSFLOAT_API_KEY}"
    })

    logging.info("Producer CSFloat iniciado em modo streaming...")
    logging.info("Tópico Kafka: %s", TOPIC)

    try:
        while True:
            try:
                params = {
                    "limit": CSFLOAT_LIMIT,
                    "sort_by": "most_recent"
                }

                response = session.get(URL, params=params, timeout=30)

                if response.status_code != 200:
                    logging.warning(
                        "Erro na resposta da API CSFloat: Status %s",
                        response.status_code
                    )
                    logging.debug("Corpo da resposta: %s", response.text[:500])
                    time.sleep(POLL_INTERVAL)
                    continue

                try:
                    data = response.json()
                except json.JSONDecodeError:
                    logging.warning("Resposta da API não é JSON válido.")
                    time.sleep(POLL_INTERVAL)
                    continue

                # A API pode devolver {"data": [...]} ou diretamente uma lista
                listings = data.get("data", []) if isinstance(data, dict) else data

                new_count = 0
                for listing in listings:
                    listing_id = listing.get("id")
                    if listing_id is None:
                        continue

                    # Idempotência em memória
                    if listing_id in seen_ids:
                        continue

                    seen_ids.add(listing_id)
                    seen_queue.append(listing_id)

                    if len(seen_queue) > SEEN_MAX_SIZE:
                        oldest = seen_queue.popleft()
                        seen_ids.discard(oldest)

                    # Metadados de auditoria para a camada Bronze
                    listing["ingestion_timestamp"] = datetime.now(
                        timezone.utc
                    ).isoformat()
                    listing["source_system"] = "CSFloat API"

                    producer.send(TOPIC, listing)
                    new_count += 1

                if new_count > 0:
                    producer.flush()
                    logging.info(
                        "Enviadas %d novas mensagens para o Kafka.",
                        new_count
                    )
                else:
                    logging.info("Nenhuma oferta nova detetada nesta ronda.")

                time.sleep(POLL_INTERVAL)

            except Exception as e:
                logging.error(
                    "Erro inesperado no loop do Producer: %s",
                    e,
                    exc_info=True
                )
                time.sleep(POLL_INTERVAL)

    except KeyboardInterrupt:
        logging.info("Producer terminado pelo utilizador.")
    finally:
        producer.close()
        session.close()


if __name__ == "__main__":
    run_producer()
