import json
import os
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import psycopg2

DEBEZIUM_URL = os.environ["DEBEZIUM_URL"]
AIRFLOW_URL = os.environ["AIRFLOW_URL"]
AIRFLOW_USER = os.environ["AIRFLOW_USER"]
AIRFLOW_PASS = os.environ["AIRFLOW_PASS"]
PG_HOST = os.environ["PG_HOST"]
PG_PORT = int(os.environ["PG_PORT"])
PG_RAW_DB = os.environ["PG_RAW_DB"]
PG_CLEAN_DB = os.environ["PG_CLEAN_DB"]
PG_USER = os.environ["PG_USER"]
PG_PASS = os.environ["PG_PASS"]


def fetch_json(url: str, headers: dict | None = None, data: bytes | None = None, timeout: float = 3.0):
    req = urllib.request.Request(url, data=data, headers=headers or {})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def collect_debezium_metrics(lines: list[str]) -> None:
    lines.append("# HELP debezium_connect_up 1 if Debezium Connect REST API is reachable")
    lines.append("# TYPE debezium_connect_up gauge")
    try:
        connectors = fetch_json(f"{DEBEZIUM_URL}/connectors")
        lines.append("debezium_connect_up 1")
    except Exception:
        lines.append("debezium_connect_up 0")
        lines.append("debezium_connectors_total 0")
        lines.append("debezium_tasks_running 0")
        lines.append("debezium_tasks_failed 0")
        return

    lines.append("# HELP debezium_connectors_total Total registered Debezium connectors")
    lines.append("# TYPE debezium_connectors_total gauge")
    lines.append(f"debezium_connectors_total {len(connectors)}")

    lines.append("# HELP debezium_connector_running 1 if connector state is RUNNING")
    lines.append("# TYPE debezium_connector_running gauge")
    lines.append("# HELP debezium_task_running 1 if connector task state is RUNNING")
    lines.append("# TYPE debezium_task_running gauge")

    running_tasks = 0
    failed_tasks = 0
    for name in connectors:
        try:
            st = fetch_json(f"{DEBEZIUM_URL}/connectors/{name}/status")
            c_state = st.get("connector", {}).get("state", "UNKNOWN")
            c_type = st.get("type", "unknown")
            c_val = 1 if c_state == "RUNNING" else 0
            lines.append(f'debezium_connector_running{{connector="{name}",type="{c_type}",state="{c_state}"}} {c_val}')
            for t in st.get("tasks", []):
                tid = t.get("id", 0)
                t_state = t.get("state", "UNKNOWN")
                t_val = 1 if t_state == "RUNNING" else 0
                if t_val:
                    running_tasks += 1
                else:
                    failed_tasks += 1
                lines.append(f'debezium_task_running{{connector="{name}",task="{tid}",state="{t_state}"}} {t_val}')
        except Exception:
            lines.append(f'debezium_connector_running{{connector="{name}",type="unknown",state="ERROR"}} 0')

    lines.append("# HELP debezium_tasks_running Total running Debezium tasks")
    lines.append("# TYPE debezium_tasks_running gauge")
    lines.append(f"debezium_tasks_running {running_tasks}")
    lines.append("# HELP debezium_tasks_failed Total non-running/failed Debezium tasks")
    lines.append("# TYPE debezium_tasks_failed gauge")
    lines.append(f"debezium_tasks_failed {failed_tasks}")


def get_airflow_token() -> str | None:
    try:
        payload = json.dumps({"username": AIRFLOW_USER, "password": AIRFLOW_PASS}).encode("utf-8")
        res = fetch_json(
            f"{AIRFLOW_URL}/auth/token",
            headers={"Content-Type": "application/json"},
            data=payload,
        )
        return res.get("access_token")
    except Exception:
        return None


def collect_airflow_metrics(lines: list[str]) -> None:
    lines.append("# HELP airflow_apiserver_up 1 if Apache Airflow API Server is reachable")
    lines.append("# TYPE airflow_apiserver_up gauge")
    try:
        health = fetch_json(f"{AIRFLOW_URL}/api/v2/monitor/health")
        lines.append("airflow_apiserver_up 1")
    except Exception:
        lines.append("airflow_apiserver_up 0")
        lines.append("airflow_metadatabase_healthy 0")
        lines.append("airflow_scheduler_healthy 0")
        lines.append("airflow_dag_processor_healthy 0")
        lines.append("airflow_dags_total 0")
        lines.append("airflow_dags_active 0")
        return

    meta_ok = 1 if health.get("metadatabase", {}).get("status") == "healthy" else 0
    sched_ok = 1 if health.get("scheduler", {}).get("status") == "healthy" else 0
    dagp_ok = 1 if health.get("dag_processor", {}).get("status") == "healthy" else 0

    lines.append("# HELP airflow_metadatabase_healthy 1 if Airflow metadatabase is healthy")
    lines.append("# TYPE airflow_metadatabase_healthy gauge")
    lines.append(f"airflow_metadatabase_healthy {meta_ok}")

    lines.append("# HELP airflow_scheduler_healthy 1 if Airflow scheduler is healthy")
    lines.append("# TYPE airflow_scheduler_healthy gauge")
    lines.append(f"airflow_scheduler_healthy {sched_ok}")

    lines.append("# HELP airflow_dag_processor_healthy 1 if Airflow DAG processor is healthy")
    lines.append("# TYPE airflow_dag_processor_healthy gauge")
    lines.append(f"airflow_dag_processor_healthy {dagp_ok}")

    token = get_airflow_token()
    dags_total = 0
    dags_active = 0
    if token:
        try:
            dags_resp = fetch_json(
                f"{AIRFLOW_URL}/api/v2/dags",
                headers={"Authorization": f"Bearer {token}"},
            )
            dags = dags_resp.get("dags", [])
            dags_total = len(dags)
            dags_active = sum(1 for d in dags if not d.get("is_paused", True))
        except Exception:
            pass

    lines.append("# HELP airflow_dags_total Total DAGs loaded in Apache Airflow")
    lines.append("# TYPE airflow_dags_total gauge")
    lines.append(f"airflow_dags_total {dags_total}")

    lines.append("# HELP airflow_dags_active Total unpaused/active DAGs in Apache Airflow")
    lines.append("# TYPE airflow_dags_active gauge")
    lines.append(f"airflow_dags_active {dags_active}")


def collect_postgres_metrics(lines: list[str]) -> None:
    try:
        raw_conn = psycopg2.connect(
            host=PG_HOST, port=PG_PORT, dbname=PG_RAW_DB, user=PG_USER, password=PG_PASS, connect_timeout=3
        )
        clean_conn = psycopg2.connect(
            host=PG_HOST, port=PG_PORT, dbname=PG_CLEAN_DB, user=PG_USER, password=PG_PASS, connect_timeout=3
        )
        try:
            with raw_conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) FROM public.csv_orders;")
                raw_cnt = cur.fetchone()[0]
            with clean_conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) FROM public.clean_orders;")
                clean_cnt = cur.fetchone()[0]
                cur.execute("SELECT COUNT(*) FROM public.rejected_orders;")
                rej_cnt = cur.fetchone()[0]
        finally:
            raw_conn.close()
            clean_conn.close()

        lag = max(0, raw_cnt - clean_cnt - rej_cnt)
        rej_rate = round((rej_cnt / raw_cnt) * 100.0, 2) if raw_cnt > 0 else 0.0

        lines.append("# HELP postgres_raw_rows Total rows in postgres_raw (public.csv_orders)")
        lines.append("# TYPE postgres_raw_rows gauge")
        lines.append(f"postgres_raw_rows {raw_cnt}")

        lines.append("# HELP postgres_clean_rows Total rows in postgres_clean (public.clean_orders)")
        lines.append("# TYPE postgres_clean_rows gauge")
        lines.append(f"postgres_clean_rows {clean_cnt}")

        lines.append("# HELP postgres_rejected_rows Total quarantined rows in public.rejected_orders")
        lines.append("# TYPE postgres_rejected_rows gauge")
        lines.append(f"postgres_rejected_rows {rej_cnt}")

        lines.append("# HELP postgres_cleaning_lag Uncleaned raw rows waiting for cleaner")
        lines.append("# TYPE postgres_cleaning_lag gauge")
        lines.append(f"postgres_cleaning_lag {lag}")

        lines.append("# HELP postgres_rejection_rate_pct Percentage of raw rows rejected by cleaner")
        lines.append("# TYPE postgres_rejection_rate_pct gauge")
        lines.append(f"postgres_rejection_rate_pct {rej_rate}")
    except Exception:
        pass


class MetricsHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        return

    def do_GET(self):
        if self.path != "/metrics":
            self.send_response(404)
            self.end_headers()
            return
        lines: list[str] = []
        collect_debezium_metrics(lines)
        collect_airflow_metrics(lines)
        collect_postgres_metrics(lines)
        body = ("\n".join(lines) + "\n").encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def main() -> None:
    server = ThreadingHTTPServer(("0.0.0.0", 9105), MetricsHandler)
    print("Debezium & Airflow Prometheus Exporter listening on :9105/metrics")
    server.serve_forever()


if __name__ == "__main__":
    main()
