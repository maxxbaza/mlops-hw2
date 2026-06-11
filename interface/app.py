import json
import os
import time
import uuid

import matplotlib.pyplot as plt
import pandas as pd
import psycopg2
import streamlit as st
from confluent_kafka import Producer

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TRANSACTIONS_TOPIC = os.getenv("KAFKA_TRANSACTIONS_TOPIC", "transactions")

REQUIRED_COLUMNS = [
    "transaction_time", "amount", "post_code", "lat", "lon", "population_city",
    "merchant_lat", "merchant_lon", "merch", "cat_id", "name_1", "name_2",
    "gender", "street", "one_city", "us_state", "jobs",
]


def get_db_connection():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "fraud_scores"),
        user=os.getenv("POSTGRES_USER", "mlops"),
        password=os.getenv("POSTGRES_PASSWORD", "mlops"),
    )


def send_dataframe_to_kafka(df: pd.DataFrame) -> int:
    producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS})
    sent = 0
    progress = st.progress(0)
    total = len(df)
    for idx, row in df.iterrows():
        record = row.where(pd.notnull(row), None).to_dict()
        transaction_id = str(record.pop("transaction_id", "") or uuid.uuid4())
        payload = {"transaction_id": transaction_id, "data": record}
        producer.produce(TRANSACTIONS_TOPIC, value=json.dumps(payload, ensure_ascii=False).encode("utf-8"))
        sent += 1
        progress.progress(sent / total)
        time.sleep(0.005)
    producer.flush()
    return sent


def load_last_frauds(limit: int = 10) -> pd.DataFrame:
    with get_db_connection() as conn:
        return pd.read_sql(
            """
            SELECT transaction_id, score, fraud_flag, created_at
            FROM scores
            WHERE fraud_flag = 1
            ORDER BY created_at DESC
            LIMIT %s;
            """,
            conn,
            params=(limit,),
        )


def load_last_scores(limit: int = 100) -> pd.DataFrame:
    with get_db_connection() as conn:
        return pd.read_sql(
            """
            SELECT transaction_id, score, fraud_flag, created_at
            FROM scores
            ORDER BY created_at DESC
            LIMIT %s;
            """,
            conn,
            params=(limit,),
        )


st.set_page_config(page_title="Realtime Fraud Detector", layout="wide")
st.title("ML Ops HW2: Realtime Fraud Detector")

page = st.sidebar.radio("Раздел", ["Отправка транзакций", "Результаты скоринга"])

if page == "Отправка транзакций":
    st.subheader("Имитация потока test.csv через Kafka")
    uploaded_file = st.file_uploader("Загрузите test.csv", type=["csv"])
    if uploaded_file is not None:
        df = pd.read_csv(uploaded_file)
        st.write(f"Строк в файле: {len(df)}")
        st.dataframe(df.head(10))
        missing = [col for col in REQUIRED_COLUMNS if col not in df.columns]
        if missing:
            st.error(f"В файле не хватает колонок: {missing}")
        else:
            if st.button("Отправить транзакции в Kafka"):
                try:
                    sent = send_dataframe_to_kafka(df)
                    st.success(f"Отправлено сообщений в Kafka topic `{TRANSACTIONS_TOPIC}`: {sent}")
                except Exception as exc:
                    st.error(f"Ошибка отправки в Kafka: {exc}")
else:
    st.subheader("Результаты из PostgreSQL")
    if st.button("Посмотреть результаты"):
        try:
            st.markdown("### Последние 10 транзакций с `fraud_flag == 1`")
            frauds = load_last_frauds(10)
            if frauds.empty:
                st.info("Пока нет транзакций с fraud_flag == 1.")
            else:
                st.dataframe(frauds)

            st.markdown("### Гистограмма скоров последних 100 транзакций")
            scores = load_last_scores(100)
            if scores.empty:
                st.info("В базе пока нет результатов скоринга.")
            else:
                fig, ax = plt.subplots()
                ax.hist(scores["score"], bins=20)
                ax.set_xlabel("score")
                ax.set_ylabel("count")
                ax.set_title("Распределение model score")
                st.pyplot(fig)
                st.dataframe(scores)
        except Exception as exc:
            st.error(f"Ошибка чтения PostgreSQL: {exc}")
