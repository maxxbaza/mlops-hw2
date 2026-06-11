import json
import logging
import os
import sys
import time

import joblib
import pandas as pd
from confluent_kafka import Consumer, Producer

sys.path.append("/app/src")
from preprocess import preprocess  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TRANSACTIONS_TOPIC = os.getenv("KAFKA_TRANSACTIONS_TOPIC", "transactions")
SCORES_TOPIC = os.getenv("KAFKA_SCORES_TOPIC", "scores")
MODEL_PATH = os.getenv("MODEL_PATH", "/app/models/model.joblib")
THRESHOLD = float(os.getenv("SCORE_THRESHOLD", "0.5"))

REQUIRED_INPUT_COLUMNS = [
    "transaction_time", "amount", "post_code", "lat", "lon", "population_city",
    "merchant_lat", "merchant_lon", "merch", "cat_id", "name_1", "name_2",
    "gender", "street", "one_city", "us_state", "jobs",
]


def wait_for_kafka() -> None:
    for attempt in range(60):
        try:
            producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS})
            producer.list_topics(timeout=5)
            logger.info("Kafka is available")
            return
        except Exception as exc:
            logger.warning("Kafka is not ready yet (%s/60): %s", attempt + 1, exc)
            time.sleep(2)
    raise RuntimeError("Kafka is not available")


def get_probability(model, X: pd.DataFrame) -> float:
    if hasattr(model, "predict_proba"):
        return float(model.predict_proba(X)[0, 1])
    prediction = model.predict(X)[0]
    return float(prediction)


def parse_transaction_message(raw_value: bytes) -> tuple[str, dict]:
    message = json.loads(raw_value.decode("utf-8"))
    if "data" in message:
        transaction = message["data"]
        transaction_id = str(message.get("transaction_id") or transaction.get("transaction_id"))
    else:
        transaction = message
        transaction_id = str(transaction.get("transaction_id"))
    if not transaction_id or transaction_id == "None":
        raise ValueError("transaction_id is missing")
    return transaction_id, transaction


def score_transaction(bundle: dict, transaction: dict) -> float:
    missing = [col for col in REQUIRED_INPUT_COLUMNS if col not in transaction]
    if missing:
        raise ValueError(f"Missing input columns: {missing}")
    raw_df = pd.DataFrame([transaction])
    X = preprocess(raw_df, stats=bundle["stats"], feature_columns=bundle["feature_columns"])
    return get_probability(bundle["model"], X)


def main() -> None:
    logger.info("Loading model bundle from %s", MODEL_PATH)
    bundle = joblib.load(MODEL_PATH)
    wait_for_kafka()

    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "group.id": "fraud-scorer",
        "auto.offset.reset": "earliest",
    })
    producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS})
    consumer.subscribe([TRANSACTIONS_TOPIC])
    logger.info("Scorer started: %s -> %s", TRANSACTIONS_TOPIC, SCORES_TOPIC)

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                logger.error("Kafka consumer error: %s", msg.error())
                continue
            try:
                transaction_id, transaction = parse_transaction_message(msg.value())
                score = score_transaction(bundle, transaction)
                result = {
                    "transaction_id": transaction_id,
                    "score": score,
                    "fraud_flag": int(score >= THRESHOLD),
                }
                producer.produce(SCORES_TOPIC, value=json.dumps(result).encode("utf-8"))
                producer.flush()
                logger.info("Scored transaction_id=%s score=%.6f fraud_flag=%s", transaction_id, score, result["fraud_flag"])
            except Exception as exc:
                logger.exception("Failed to process message: %s", exc)
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
