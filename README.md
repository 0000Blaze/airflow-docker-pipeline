# Airflow Demo Pipeline (CSV → Transform → Postgres)

A minimal, production-style Airflow demo pipeline you can run locally with Docker.

## What it does

**Pipeline**
1. Waits for an input CSV file
2. Validates schema + types
3. Deduplicates by `order_id` (keeps latest `order_ts`)
4. Derives `total = qty * unit_price`
5. Stages cleaned data to a local file (avoids pushing payloads through XCom)
6. Loads into Postgres using an **idempotent upsert**
7. Runs basic Data Quality checks
8. Cleans up staged file on success

**Key engineering signals**
- Retries + SLA
- Idempotent upsert (`ON CONFLICT DO UPDATE`)
- Avoids large XCom payloads (passes only a staged file path)
- Dockerized and reproducible

---

## Repo structure
# Airflow Demo Pipeline (CSV → Transform → Postgres)

A minimal, production-style Airflow demo pipeline you can run locally with Docker.

## What it does

**Pipeline**
1. Waits for an input CSV file
2. Validates schema + types
3. Deduplicates by `order_id` (keeps latest `order_ts`)
4. Derives `total = qty * unit_price`
5. Stages cleaned data to a local file (avoids pushing payloads through XCom)
6. Loads into Postgres using an **idempotent upsert**
7. Runs basic Data Quality checks
8. Cleans up staged file on success

**Key engineering signals**
- Retries + SLA
- Idempotent upsert (`ON CONFLICT DO UPDATE`)
- Avoids large XCom payloads (passes only a staged file path)
- Dockerized and reproducible

---

## Repo structure
.
├── dags/
│ └── demo_csv_to_postgres.py
├── data/
│ ├── input/
│ │ └── sample_orders.csv
│ └── staging/
├── requirements/
│ └── requirements.txt
├── docker-compose.yaml
└── .env


---

## Prerequisites
- Docker Desktop (Windows/Mac/Linux)
- Docker Compose

---

## Start Airflow

From the repo root:

```bash
docker compose up airflow-init
docker compose up -d