import json
import logging
import os
import time

import psycopg2
from confluent_kafka import Consumer

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
SCORES_TOPIC = os.getenv("KAFKA_SCORES_TOPIC", "scores")


def db_config() -> dict:
    return {
        "host": os.getenv("POSTGRES_HOST", "postgres"),
        "port": int(os.getenv("POSTGRES_PORT", "5432")),
        "dbname": os.getenv("POSTGRES_DB", "fraud_scores"),
        "user": os.getenv("POSTGRES_USER", "mlops"),
        "password": os.getenv("POSTGRES_PASSWORD", "mlops"),
    }


def wait_for_db():
    for attempt in range(60):
        try:
            conn = psycopg2.connect(**db_config())
            conn.close()
            logger.info("PostgreSQL is available")
            return
        except Exception as exc:
            logger.warning("PostgreSQL is not ready yet (%s/60): %s", attempt + 1, exc)
            time.sleep(2)
    raise RuntimeError("PostgreSQL is not available")


def create_table(conn) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS scores (
                id SERIAL PRIMARY KEY,
                transaction_id TEXT NOT NULL,
                score DOUBLE PRECISION NOT NULL,
                fraud_flag INTEGER NOT NULL,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            """
        )
    conn.commit()


def insert_score(conn, data: dict) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO scores (transaction_id, score, fraud_flag)
            VALUES (%s, %s, %s);
            """,
            (str(data["transaction_id"]), float(data["score"]), int(data["fraud_flag"])),
        )
    conn.commit()


def main() -> None:
    wait_for_db()
    conn = psycopg2.connect(**db_config())
    create_table(conn)

    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "group.id": "scores-writer",
        "auto.offset.reset": "earliest",
    })
    consumer.subscribe([SCORES_TOPIC])
    logger.info("Scores writer started. Topic: %s", SCORES_TOPIC)

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                logger.error("Kafka consumer error: %s", msg.error())
                continue
            try:
                data = json.loads(msg.value().decode("utf-8"))
                if isinstance(data, list):
                    for item in data:
                        insert_score(conn, item)
                else:
                    insert_score(conn, data)
                logger.info("Inserted score message into PostgreSQL")
            except Exception as exc:
                logger.exception("Failed to write score: %s", exc)
    finally:
        consumer.close()
        conn.close()


if __name__ == "__main__":
    main()
