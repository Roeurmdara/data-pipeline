from datetime import datetime
import json
import urllib.request

from airflow.decorators import dag, task


@dag(
    dag_id="kafka_debezium_health_check",
    description="Checks Debezium Connect connectors and logs status for monitoring demo",
    start_date=datetime(2026, 1, 1),
    schedule="*/5 * * * *",
    catchup=False,
    tags=["kafka", "debezium", "monitoring"],
)
def kafka_debezium_health_check():
    @task
    def check_debezium_connectors() -> dict:
        url = "http://host.docker.internal:8083/connectors"
        try:
            with urllib.request.urlopen(url, timeout=5) as resp:
                connectors = json.loads(resp.read().decode("utf-8"))
            print(f"Debezium Connect reachable. Connectors: {connectors}")
            return {"status": "ok", "connectors": connectors}
        except Exception as exc:
            print(f"Debezium Connect check warning: {exc}")
            return {"status": "unreachable", "error": str(exc)}

    @task
    def summarize_pipeline(result: dict) -> None:
        print(f"Pipeline health summary: {json.dumps(result)}")

    summarize_pipeline(check_debezium_connectors())


kafka_debezium_health_check()
