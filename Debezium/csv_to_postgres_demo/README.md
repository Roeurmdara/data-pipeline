# Real-Time CSV to PostgreSQL Demo (Kafka + Debezium JDBC Sink)

## Architecture

```text
orders.csv  --(csv_producer.py)-->  Kafka (csv_orders)  --(Debezium JDBC Sink)-->  PostgreSQL (localhost:5433 / kafka.public.csv_orders)
```

1. **`generate_csv.py`** creates `orders.csv` and can append new rows every few seconds (`--live`).
2. **`csv_producer.py`** tails `orders.csv` in real time and publishes each row to Kafka topic `csv_orders` using Kafka Connect JSON schema + payload.
3. **Debezium JDBC Sink Connector** (`csv-to-postgres-sink` via `io.debezium.connector.jdbc.JdbcSinkConnector`) consumes `csv_orders`, auto-creates `public.csv_orders` in PostgreSQL, and upserts rows in real time.

## Run Live Demo (2 Terminals)

**Terminal 1 — Start real-time CSV watcher -> Kafka producer:**
```powershell
python Debezium/csv_to_postgres_demo/csv_producer.py
```

**Terminal 2 — Append live rows into `orders.csv`:**
```powershell
python Debezium/csv_to_postgres_demo/generate_csv.py --live --count 5 --interval 2
```

## Verify Results

- **Kafka UI**: http://localhost:8085 (topic `csv_orders`)
- **Debezium Connector Status**:
  ```powershell
  Invoke-RestMethod http://localhost:8083/connectors/csv-to-postgres-sink/status | ConvertTo-Json -Depth 4
  ```
- **Query PostgreSQL (`localhost:5433`, db `kafka`, user `postgres`):**
  ```powershell
  docker exec -e PGPASSWORD=1234 postgres-db psql -h host.docker.internal -p 5433 -U postgres -d kafka -c "SELECT * FROM csv_orders ORDER BY order_id;"
  ```
