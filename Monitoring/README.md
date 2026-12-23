# Grafana + Prometheus Monitoring (Kafka, Debezium & Apache Airflow)

## Services
- **Grafana:** http://localhost:3000 (login: `admin` / `admin`) — opens directly to the pre-built **Kafka, Debezium & Apache Airflow Monitoring** dashboard (auto-refreshes every 5s)
- **Prometheus:** http://localhost:9090 (targets: `kafka-exporter:9308` and `pipeline-exporter:9105`)
- **Kafka Exporter:** scrapes Kafka broker (`host.docker.internal:9092`) for broker status, topic message offsets (`csv_orders`, `csv_orders_dlq`), throughput, and consumer group lag
- **Pipeline Exporter:** scrapes Debezium Connect (`http://host.docker.internal:8083`) and Apache Airflow (`http://host.docker.internal:8081`) for connector/task states and Airflow component health

## Start Everything
```powershell
docker compose -f Debezium/docker-compose.yml up -d
docker compose -f AirFlow/docker-compose.yml up -d
docker compose -f Monitoring/docker-compose.yml up -d
```

## Stop Monitoring
```powershell
docker compose -f Monitoring/docker-compose.yml down
```
