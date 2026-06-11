# ML Ops HW2 — Realtime Fraud Detector

Проект для домашнего задания №2 по ML Ops. Сервис развивает HW1: вместо чтения статичного файла внутри контейнера транзакции отправляются потоком в Kafka, далее отдельный сервис делает препроцессинг и inference модели, публикует результат в Kafka topic `scores`, а отдельный writer сохраняет результаты в PostgreSQL.


## Что реализовано

- `docker-compose.yml` поднимает все контейнеры в одной сети.
- `interface` — Streamlit UI для имитации потока транзакций из `test.csv`.
- `scorer` — сервис скоринга:
  - читает сообщения из Kafka topic `transactions`;
  - применяет препроцессинг из HW1;
  - загружает `model.joblib` из HW1;
  - считает `score` и `fraud_flag`;
  - пишет результат в Kafka topic `scores`.
- `postgres` — база PostgreSQL с таблицей-витриной `scores`.
- `scores_writer` — отдельный сервис:
  - читает Kafka topic `scores`;
  - сохраняет `transaction_id`, `score`, `fraud_flag` в PostgreSQL.
- В Streamlit есть раздел **Результаты скоринга** с кнопкой **Посмотреть результаты**:
  - выводит 10 последних записей с `fraud_flag == 1`;
  - строит гистограмму скоров последних 100 транзакций.
- Есть `sample_data/test.csv` для быстрой проверки.

## Архитектура

```text
Streamlit UI
    |
    v
Kafka topic: transactions
    |
    v
scorer service
    |-- preprocess.py из HW1
    |-- model.joblib из HW1
    v
Kafka topic: scores
    |
    v
scores_writer service
    |
    v
PostgreSQL table: scores
```

## Структура проекта

```text
.
├── docker-compose.yml
├── .env.example
├── postgres/
│   └── init.sql
├── scorer/
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── app.py
│   ├── models/
│   │   └── model.joblib
│   └── src/
│       └── preprocess.py
├── scores_writer/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── app.py
├── interface/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── app.py
└── sample_data/
    └── test.csv
```

## Быстрый запуск

1. Скопировать `.env.example` в `.env`:

```bash
cp .env.example .env
```

На Windows PowerShell:

```powershell
Copy-Item .env.example .env
```

2. Собрать и поднять контейнеры:

```bash
docker compose up --build
```

3. Открыть Streamlit UI:

```text
http://localhost:8501
```

4. В разделе **Отправка транзакций** загрузить файл:

```text
sample_data/test.csv
```

5. Нажать кнопку **Отправить транзакции в Kafka**.

6. Перейти в раздел **Результаты скоринга** и нажать **Посмотреть результаты**.

