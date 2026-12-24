# Real-Time Data Engineering Platform Demo

A complete, Dockerized real-time data pipeline demonstrating **Raw → Clean** streaming ingestion, **Dead Letter Queue (DLQ)** error handling, **no-code ETL**, **workflow orchestration**, **observability**, and **live dashboards**.

**Stack:** Apache Kafka · Debezium Connect · PostgreSQL (Raw `kafka` + Clean `kaf_clean`) · Python · Apache NiFi · Apache Airflow 3 · Prometheus · Grafana · Streamlit

---

## 1. End-to-End Architecture

![Real-Time Data Engineering Platform Architecture](docs/architecture_flow.jpg)

```mermaid
flowchart LR
    CSV["stream_csv_10s.py\n(10s messy + invalid rows)"] --> K["Apache Kafka\n(csv_orders)"]
    K -->|Invalid JSON| DLQ["Dead Letter Queue\n(csv_orders_dlq)"]
    K --> DBZ["Debezium JDBC Sink\n(UPSERT on order_id)"]
    DBZ --> RAW[("PostgreSQL RAW\nkafka.public.csv_orders")]
    RAW -->|LISTEN / NOTIFY| CLN["stream_cleaner.py\n(Trim, Normalize, Validate)"]
    CLN -->|Valid| CLEAN[("PostgreSQL CLEAN\nkaf_clean.public.clean_orders")]
    CLN -->|Invalid rules| REJ[("Quarantine\nkaf_clean.public.rejected_orders")]

    NIFI["Apache NiFi\n(GetFile -> PutDatabaseRecord)"] --> RAWN[("kafka.public.nifi_orders")]
    AF["Apache Airflow 3\n(Health & Reconciliation DAGs)"] -.-> DBZ
    AF -.-> CLEAN
    PROM["Prometheus"] --> GRAF["Grafana (:3000)"]
    CLEAN --> ST["Streamlit Dashboard (:8501)"]
    CLEAN --> WEB["Live SSE Web App (:5050)"]
```

---

## 2. Project Structure

```text
.
├── .env                               # Local secrets (gitignored — never commit)
├── .env.example                       # Safe template for all environment variables
├── .gitignore
├── requirements.txt                   # Python dependencies
├── README.md                          # This guide
├── config/
│   └── env_loader.py                  # Shared .env loader & DB config helpers
├── scripts/
│   └── register_connectors.py         # Renders connector templates with .env & registers in Debezium
├── Debezium/
│   ├── docker-compose.yml             # Kafka, Kafka UI, Debezium Connect, Docker Postgres
│   └── csv_to_postgres_demo/
│       ├── jdbc-sink-connector.json   # Debezium JDBC Sink + DLQ config template
│       ├── raw-cdc-source-connector.json
│       ├── init_clean_schema.sql      # Creates clean_orders, rejected_orders, reconciliation_audit
│       ├── setup_realtime_notify.sql  # PostgreSQL LISTEN/NOTIFY triggers
│       ├── stream_csv_10s.py          # 10s messy CSV -> Kafka producer
│       ├── stream_cleaner.py          # Real-time Raw -> Clean Python cleaner
│       ├── pg_live_dashboard.py       # 3-stage SSE live web viewer (:5050)
│       └── pg_realtime_listener.py    # Terminal zero-polling Postgres push viewer
├── AirFlow/
│   ├── docker-compose.yml             # Apache Airflow 3 (API Server, Scheduler, DAG Processor)
│   └── dags/
│       ├── pipeline_health_check_dag.py       # Every 5m: checks Debezium + DLQ
│       └── raw_vs_clean_reconciliation_dag.py # Every 15m: reconciles kafka vs kaf_clean
├── Monitoring/
│   ├── docker-compose.yml             # Prometheus, Grafana, Kafka Exporter, Pipeline Exporter
│   ├── prometheus.yml                 # 5s scrape targets
│   ├── pipeline_exporter.py           # Exposes Debezium, Airflow, and Raw/Clean Postgres metrics
│   └── grafana/                       # Auto-provisioned Prometheus datasource & dashboard JSON
├── Streamlit/
│   ├── app.py                         # 3-stage Streamlit 1.68 dashboard with ECharts (:8501)
│   └── .streamlit/config.toml         # Dark theme config
├── NiFi/
│   ├── docker-compose.yml             # Apache NiFi 2.x (:8443)
│   ├── init_db.sql                    # Creates kafka.public.nifi_orders
│   ├── setup_nifi_flow.py             # Builds GetFile -> PutDatabaseRecord -> Funnel via API
│   └── generate_orders.py             # Drops live CSV batches into NiFi/data/input/
└── kaf/
    └── docker-compose.yml             # Optional standalone Kafka + Kafka UI
```

---

## 3. Prerequisites & Configuration

1. **Install Python dependencies:**
   ```powershell
   python -m pip install -r requirements.txt
   ```
2. **Configure environment variables (all credentials live in `.env`):**
   ```powershell
   Copy-Item .env.example .env
   ```
   Edit `.env` with your PostgreSQL, Airflow, Grafana, and NiFi passwords. **Never commit `.env`.**
3. **Start Docker Desktop** and ensure your local PostgreSQL (`PG_HOST:PG_PORT`) is running with databases `kafka` (Raw) and `kaf_clean` (Clean).

---

## 4. Full End-to-End Demo & Test Playbook

Run all commands from the project root (`c:\Users\Roeurm Dara\Downloads\kafka`).

### Step 1 — Start All Docker Stacks (using root `.env`)
```powershell
docker compose --env-file .env -f Debezium/docker-compose.yml up -d
docker compose --env-file .env -f AirFlow/docker-compose.yml up -d
docker compose --env-file .env -f Monitoring/docker-compose.yml up -d
# Optional (if also demoing Apache NiFi):
docker compose --env-file .env -f NiFi/docker-compose.yml up -d
```

### Step 2 — Verify Containers & Register Debezium Connector
Wait ~15 seconds for Debezium Connect to boot, then register `csv-to-postgres-sink` from `.env`:
```powershell
python scripts/register_connectors.py
Invoke-RestMethod http://localhost:8083/connectors/csv-to-postgres-sink/status | ConvertTo-Json -Depth 4
```
Expected: `connector.state = RUNNING`, `tasks[0].state = RUNNING`.

### Step 3 — Start Real-Time Cleaner & 10-Second Producer (2 Terminals)
- **Terminal 1 (Real-Time Python Cleaner — `kafka` → `kaf_clean`):**
  ```powershell
  python -u Debezium/csv_to_postgres_demo/stream_cleaner.py
  ```
- **Terminal 2 (10-Second Messy CSV Producer → Kafka `csv_orders`):**
  ```powershell
  python -u Debezium/csv_to_postgres_demo/stream_csv_10s.py --interval 10
  ```

### Step 4 — Start Live Dashboards (2 Terminals)
- **Terminal 3 (Streamlit BI & ECharts Dashboard — `:8501`):**
  ```powershell
  streamlit run Streamlit/app.py --server.port 8501
  ```
- **Terminal 4 (3-Stage SSE Live Web Viewer — `:5050`):**
  ```powershell
  python -u Debezium/csv_to_postgres_demo/pg_live_dashboard.py
  ```

### Step 5 — Verify Every UI & Test Error Handling

| UI | URL | Credentials (from `.env`) | What to Verify |
|---|---|---|---|
| **Streamlit Dashboard** | http://localhost:8501 | *(none)* | Switch between all 3 stages: Raw/DLQ, Before→After Diff, Clean ECharts & Audit. Click **Simulate bad JSON (DLQ)** to test error capture. |
| **3-Stage Live SSE App** | http://localhost:5050 | *(none)* | Watch rows flash blue (Kafka) → green (Clean Postgres) every 10s. |
| **Grafana Monitoring** | http://localhost:3000 | `GRAFANA_ADMIN_USER` / `GRAFANA_ADMIN_PASSWORD` | Set time range to **Last 15 minutes**. Verify Kafka, Debezium, Airflow, and Raw vs Clean Postgres panels are all populated. |
| **Apache Airflow 3** | http://localhost:8081 | `AIRFLOW_WWW_USER` / `AIRFLOW_WWW_PASSWORD` | Unpause & trigger `kafka_debezium_health_check` and `raw_vs_clean_reconciliation`. Verify both succeed (green). |
| **Kafka UI** | http://localhost:8085 | *(none)* | Inspect `csv_orders` (Live messages) and `csv_orders_dlq` (corrupted messages with exception headers). |
| **Prometheus** | http://localhost:9090 | *(none)* | Check `Status → Targets`: `kafka` and `debezium-and-airflow` are **UP**. |
| **Apache NiFi** *(optional)* | https://localhost:8443/nifi | `NIFI_USER` / `NIFI_PASSWORD` | Open `CSV to PostgreSQL Demo`, run `python NiFi/generate_orders.py --rows 3 --batches 3 --interval 2`. |

### Step 6 — Verify PostgreSQL Tables Directly (SQL)
- **RAW DB (`kafka`):**
  ```sql
  SELECT order_id, customer_name, product, quantity, price, status, created_at
  FROM public.csv_orders ORDER BY order_id DESC LIMIT 10;
  ```
- **CLEAN DB (`kaf_clean`):**
  ```sql
  SELECT order_id, customer_name, product, quantity, price, status, created_at_utc, changes_applied
  FROM public.clean_orders ORDER BY order_id DESC LIMIT 10;

  SELECT id, order_id, rejection_reason, rejected_at
  FROM public.rejected_orders ORDER BY id DESC LIMIT 10;

  SELECT * FROM public.reconciliation_audit ORDER BY id DESC LIMIT 5;
  ```

### Step 7 — Stop Everything Cleanly
Press **`Ctrl + C`** in your Python/Streamlit terminals, and optionally stop Docker stacks:
```powershell
docker compose --env-file .env -f Monitoring/docker-compose.yml down
docker compose --env-file .env -f AirFlow/docker-compose.yml down
docker compose --env-file .env -f Debezium/docker-compose.yml down
docker compose --env-file .env -f NiFi/docker-compose.yml down
```
