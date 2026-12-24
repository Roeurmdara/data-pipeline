from datetime import datetime, timedelta
import json
import os

import psycopg2
from airflow.decorators import dag, task

RAW_DB_CONFIG = {
    "host": os.getenv("PG_DOCKER_HOST", "host.docker.internal"),
    "port": int(os.getenv("PG_PORT", "5433")),
    "dbname": os.getenv("PG_RAW_DB", "kafka"),
    "user": os.getenv("PG_USER", "postgres"),
    "password": os.environ["PG_PASSWORD"],
}

CLEAN_DB_CONFIG = {
    "host": os.getenv("PG_DOCKER_HOST", "host.docker.internal"),
    "port": int(os.getenv("PG_PORT", "5433")),
    "dbname": os.getenv("PG_CLEAN_DB", "kaf_clean"),
    "user": os.getenv("PG_USER", "postgres"),
    "password": os.environ["PG_PASSWORD"],
}


@dag(
    dag_id="raw_vs_clean_reconciliation",
    description="Reconciles row counts & freshness between postgres_raw (csv_orders) and postgres_clean (clean_orders)",
    start_date=datetime(2026, 1, 1),
    schedule="*/15 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(seconds=30),
        "execution_timeout": timedelta(minutes=3),
    },
    tags=["postgres", "reconciliation", "data-quality"],
)
def raw_vs_clean_reconciliation():
    @task
    def collect_counts() -> dict:
        raw_conn = psycopg2.connect(**RAW_DB_CONFIG)
        clean_conn = psycopg2.connect(**CLEAN_DB_CONFIG)
        try:
            with raw_conn.cursor() as cur:
                cur.execute("SELECT COUNT(*), MAX(order_id) FROM public.csv_orders;")
                raw_count, raw_max_id = cur.fetchone()
            with clean_conn.cursor() as cur:
                cur.execute("SELECT COUNT(*), MAX(order_id) FROM public.clean_orders;")
                clean_count, clean_max_id = cur.fetchone()
                cur.execute("SELECT COUNT(*) FROM public.rejected_orders;")
                rejected_count = cur.fetchone()[0]
        finally:
            raw_conn.close()
            clean_conn.close()

        discrepancy = raw_count - (clean_count + rejected_count)
        status = "MATCHED" if abs(discrepancy) <= 5 else "DISCREPANCY_DETECTED"
        result = {
            "raw_count": raw_count,
            "raw_max_id": raw_max_id,
            "clean_count": clean_count,
            "clean_max_id": clean_max_id,
            "rejected_count": rejected_count,
            "discrepancy": discrepancy,
            "status": status,
        }
        print(f"Reconciliation metrics: {json.dumps(result)}")
        return result

    @task
    def record_audit(metrics: dict) -> None:
        conn = psycopg2.connect(**CLEAN_DB_CONFIG)
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO public.reconciliation_audit
                        (raw_count, clean_count, rejected_count, discrepancy, status)
                    VALUES (%s, %s, %s, %s, %s);
                    """,
                    (
                        metrics["raw_count"],
                        metrics["clean_count"],
                        metrics["rejected_count"],
                        metrics["discrepancy"],
                        metrics["status"],
                    ),
                )
            conn.commit()
        finally:
            conn.close()

        if metrics["status"] != "MATCHED":
            print(f"WARNING: Raw vs Clean discrepancy = {metrics['discrepancy']} rows")
        else:
            print("Reconciliation PASSED and written to public.reconciliation_audit.")

    record_audit(collect_counts())


raw_vs_clean_reconciliation()
