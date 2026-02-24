from __future__ import annotations

import os
import re
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Tuple

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values

from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.operators.python import PythonOperator
from airflow.sensors.filesystem import FileSensor


# -----------------------------
# Config
# -----------------------------
INPUT_PATH = "/opt/airflow/data/input/sample_orders.csv"
STAGING_DIR = "/opt/airflow/data/staging"

DW_CONN: Dict[str, Any] = {
    "host": "postgres_dw",
    "port": 5432,
    "dbname": "warehouse",
    "user": "dw",
    "password": "dw",
}

TARGET_TABLE = "public.orders_clean"

REQUIRED_COLS = {"order_id", "order_ts", "customer_id", "product", "qty", "unit_price"}

CREATE_TABLE_SQL = f"""
CREATE TABLE IF NOT EXISTS {TARGET_TABLE} (
  order_id BIGINT PRIMARY KEY,
  order_ts TIMESTAMP NOT NULL,
  customer_id BIGINT NOT NULL,
  product TEXT NOT NULL,
  qty INTEGER NOT NULL,
  unit_price NUMERIC(12,2) NOT NULL,
  total NUMERIC(12,2) NOT NULL,
  ingested_at TIMESTAMP NOT NULL
);
"""

UPSERT_SQL = f"""
INSERT INTO {TARGET_TABLE}
(order_id, order_ts, customer_id, product, qty, unit_price, total, ingested_at)
VALUES %s
ON CONFLICT (order_id)
DO UPDATE SET
  order_ts = EXCLUDED.order_ts,
  customer_id = EXCLUDED.customer_id,
  product = EXCLUDED.product,
  qty = EXCLUDED.qty,
  unit_price = EXCLUDED.unit_price,
  total = EXCLUDED.total,
  ingested_at = EXCLUDED.ingested_at;
"""


def _safe_run_id(run_id: str) -> str:
    # Keep filenames predictable across OS/filesystems
    return re.sub(r"[^A-Za-z0-9_.-]+", "_", run_id)


def log_failure_callback(context: Dict[str, Any]) -> None:
    ti = context.get("ti")
    exc = context.get("exception")
    print(
        {
            "event": "task_failed",
            "dag_id": context.get("dag").dag_id if context.get("dag") else None,
            "task_id": getattr(ti, "task_id", None),
            "run_id": context.get("run_id"),
            "try_number": getattr(ti, "try_number", None),
            "exception": repr(exc),
        }
    )


def create_table_if_missing() -> None:
    with psycopg2.connect(**DW_CONN) as conn:
        with conn.cursor() as cur:
            cur.execute(CREATE_TABLE_SQL)


def transform_csv(**context: Any) -> None:
    """
    Read raw CSV, validate schema, clean types, dedupe by order_id, derive total,
    and stage the cleaned dataset to a local file.
    """
    if not os.path.exists(INPUT_PATH):
        raise AirflowException(f"Input file not found: {INPUT_PATH}")

    df = pd.read_csv(INPUT_PATH)

    missing = REQUIRED_COLS - set(df.columns)
    if missing:
        raise AirflowException(f"Missing required columns: {sorted(missing)}")

    # Typing & parsing
    df["order_id"] = df["order_id"].astype("int64")
    df["customer_id"] = df["customer_id"].astype("int64")
    df["qty"] = df["qty"].astype("int64")
    df["unit_price"] = df["unit_price"].astype("float64")
    df["order_ts"] = pd.to_datetime(df["order_ts"], errors="raise")

    # Dedupe by PK: keep latest order_ts for each order_id
    df = (
        df.sort_values(["order_id", "order_ts"])
        .drop_duplicates(subset=["order_id"], keep="last")
        .reset_index(drop=True)
    )

    # Derived field
    df["total"] = (df["qty"] * df["unit_price"]).round(2)

    # Use UTC for consistency
    df["ingested_at"] = datetime.now(timezone.utc).replace(tzinfo=None)

    # Stage to file (XCom carries only the file path)
    run_id = _safe_run_id(context["run_id"])
    Path(STAGING_DIR).mkdir(parents=True, exist_ok=True)

    out_path = f"{STAGING_DIR}/orders_clean__{run_id}.csv"
    df.to_csv(out_path, index=False)

    # Minimal metadata in XCom (good practice)
    ti = context["ti"]
    ti.xcom_push(key="staged_path", value=out_path)
    ti.xcom_push(key="rowcount", value=int(len(df)))

    print(
        {
            "event": "transform_done",
            "input_path": INPUT_PATH,
            "staged_path": out_path,
            "rows_staged": int(len(df)),
        }
    )


def load_to_postgres(**context: Any) -> None:
    """
    Load staged CSV to Postgres using an idempotent upsert.
    """
    ti = context["ti"]
    staged_path = ti.xcom_pull(key="staged_path", task_ids="transform_csv")

    if not staged_path or not os.path.exists(staged_path):
        raise AirflowException(f"Staged file not found: {staged_path}")

    df = pd.read_csv(staged_path)
    if df.empty:
        raise AirflowException("No rows to load (staged file empty)")

    # Parse timestamps back (CSV stores as strings)
    df["order_ts"] = pd.to_datetime(df["order_ts"], errors="raise")
    df["ingested_at"] = pd.to_datetime(df["ingested_at"], errors="raise")

    rows: List[Tuple[Any, ...]] = list(
        df[
            ["order_id", "order_ts", "customer_id", "product", "qty", "unit_price", "total", "ingested_at"]
        ].itertuples(index=False, name=None)
    )

    create_table_if_missing()

    with psycopg2.connect(**DW_CONN) as conn:
        with conn.cursor() as cur:
            execute_values(cur, UPSERT_SQL, rows, page_size=1000)

    print(
        {
            "event": "load_done",
            "staged_path": staged_path,
            "rows_loaded_this_run": len(rows),
        }
    )


def dq_checks(**context: Any) -> None:
    """
    Simple DQ gates:
      - table not empty
      - no negative totals
    """
    ti = context["ti"]
    expected = ti.xcom_pull(key="rowcount", task_ids="transform_csv")
    if expected is None:
        raise AirflowException("Missing expected rowcount from XCom")

    with psycopg2.connect(**DW_CONN) as conn:
        with conn.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM {TARGET_TABLE};")
            total_rows = int(cur.fetchone()[0])

            cur.execute(f"SELECT COUNT(*) FROM {TARGET_TABLE} WHERE total < 0;")
            negative_totals = int(cur.fetchone()[0])

    if total_rows <= 0:
        raise AirflowException("DQ failed: target table is empty")
    if negative_totals != 0:
        raise AirflowException(f"DQ failed: found {negative_totals} rows with total < 0")

    print(
        {
            "event": "dq_passed",
            "expected_loaded_this_run": int(expected),
            "total_rows_in_table": total_rows,
            "negative_totals": negative_totals,
        }
    )


def cleanup_staging(**context: Any) -> None:
    """
    Cleanup staged file to keep /data tidy after a successful run.
    """
    ti = context["ti"]
    staged_path = ti.xcom_pull(key="staged_path", task_ids="transform_csv")

    if staged_path and os.path.exists(staged_path):
        os.remove(staged_path)
        print({"event": "cleanup_done", "deleted": staged_path})
    else:
        print({"event": "cleanup_skipped", "reason": "staged file not found", "staged_path": staged_path})


default_args = {
    "owner": "rohan",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "on_failure_callback": log_failure_callback,
    "sla": timedelta(minutes=30),
}

with DAG(
    dag_id="demo_csv_to_postgres",
    start_date=datetime(2026, 2, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["demo", "etl", "postgres"],
) as dag:

    wait_for_file = FileSensor(
        task_id="wait_for_input_file",
        filepath=INPUT_PATH,
        poke_interval=10,
        timeout=600,  # more forgiving for local dev
        mode="poke",
    )

    transform = PythonOperator(task_id="transform_csv", python_callable=transform_csv)
    load = PythonOperator(task_id="load_to_postgres", python_callable=load_to_postgres)
    dq = PythonOperator(task_id="dq_checks", python_callable=dq_checks)

    cleanup = PythonOperator(task_id="cleanup_staging", python_callable=cleanup_staging)

    wait_for_file >> transform >> load >> dq >> cleanup