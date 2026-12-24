from datetime import datetime, timedelta
import json
import os
import urllib.parse
import urllib.request

from airflow.decorators import dag, task

DEBEZIUM_URL = os.getenv("DEBEZIUM_DOCKER_URL", "http://host.docker.internal:8083")
PROMETHEUS_URL = os.getenv("PROMETHEUS_DOCKER_URL", "http://host.docker.internal:9090")
REQUIRED_CONNECTORS = ["csv-to-postgres-sink"]


@dag(
    dag_id="kafka_debezium_health_check",
    description="Monitors Debezium connectors (RUNNING) and Kafka DLQ count every 5 minutes",
    start_date=datetime(2026, 1, 1),
    schedule="*/5 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(seconds=30),
        "execution_timeout": timedelta(minutes=2),
    },
    tags=["kafka", "debezium", "monitoring"],
)
def kafka_debezium_health_check():
    @task
    def check_debezium_connectors() -> dict:
        with urllib.request.urlopen(f"{DEBEZIUM_URL}/connectors", timeout=5) as resp:
            connectors = json.loads(resp.read().decode("utf-8"))

        statuses = {}
        unhealthy = []
        for name in REQUIRED_CONNECTORS:
            if name not in connectors:
                unhealthy.append(f"Missing connector: {name}")
                continue
            with urllib.request.urlopen(f"{DEBEZIUM_URL}/connectors/{name}/status", timeout=5) as r:
                st = json.loads(r.read().decode("utf-8"))
            c_state = st.get("connector", {}).get("state")
            t_states = [t.get("state") for t in st.get("tasks", [])]
            statuses[name] = {"connector": c_state, "tasks": t_states}
            if c_state != "RUNNING" or not t_states or any(s != "RUNNING" for s in t_states):
                unhealthy.append(f"{name}: connector={c_state}, tasks={t_states}")

        if unhealthy:
            raise RuntimeError(f"Unhealthy Debezium connectors detected: {unhealthy}")

        print(f"All required Debezium connectors healthy: {json.dumps(statuses)}")
        return statuses

    @task
    def check_dlq_count() -> int:
        query = urllib.parse.quote('sum(kafka_topic_partition_current_offset{topic="csv_orders_dlq"}) or vector(0)')
        with urllib.request.urlopen(f"{PROMETHEUS_URL}/api/v1/query?query={query}", timeout=5) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        results = data.get("data", {}).get("result", [])
        dlq_count = int(float(results[0]["value"][1])) if results else 0
        print(f"Current Kafka DLQ (csv_orders_dlq) message count: {dlq_count}")
        return dlq_count

    @task
    def summarize_health(connectors: dict, dlq_count: int) -> None:
        print(json.dumps({"connectors": connectors, "dlq_count": dlq_count, "status": "HEALTHY"}, indent=2))

    summarize_health(check_debezium_connectors(), check_dlq_count())


kafka_debezium_health_check()
