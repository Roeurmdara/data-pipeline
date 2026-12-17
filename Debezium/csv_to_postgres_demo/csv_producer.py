import argparse
import csv
import json
import time
from pathlib import Path

from kafka import KafkaProducer

CSV_PATH = Path(__file__).parent / "orders.csv"
TOPIC = "csv_orders"
BOOTSTRAP_SERVERS = "localhost:9092"

KEY_SCHEMA = {
    "type": "struct",
    "optional": False,
    "name": "csv_orders.Key",
    "fields": [
        {"field": "order_id", "type": "int32", "optional": False},
    ],
}

VALUE_SCHEMA = {
    "type": "struct",
    "optional": False,
    "name": "csv_orders.Value",
    "fields": [
        {"field": "order_id", "type": "int32", "optional": False},
        {"field": "customer_name", "type": "string", "optional": True},
        {"field": "product", "type": "string", "optional": True},
        {"field": "quantity", "type": "int32", "optional": True},
        {"field": "price", "type": "double", "optional": True},
        {"field": "status", "type": "string", "optional": True},
        {"field": "created_at", "type": "string", "optional": True},
    ],
}


def build_messages(row: dict) -> tuple[dict, dict]:
    order_id = int(row["order_id"])
    key_msg = {
        "schema": KEY_SCHEMA,
        "payload": {"order_id": order_id},
    }
    value_msg = {
        "schema": VALUE_SCHEMA,
        "payload": {
            "order_id": order_id,
            "customer_name": row["customer_name"],
            "product": row["product"],
            "quantity": int(row["quantity"]),
            "price": float(row["price"]),
            "status": row["status"],
            "created_at": row["created_at"],
        },
    }
    return key_msg, value_msg


def stream_csv(csv_path: Path, topic: str, bootstrap_servers: str, once: bool, poll_interval: float) -> None:
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        key_serializer=lambda v: json.dumps(v).encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    print(f"Watching {csv_path} -> Kafka topic '{topic}' ({bootstrap_servers})...")
    while not csv_path.exists():
        print(f"Waiting for {csv_path} to be created...")
        time.sleep(1.0)

    sent_count = 0
    with csv_path.open("r", newline="", encoding="utf-8") as f:
        header_line = f.readline()
        headers = next(csv.reader([header_line]))

        try:
            while True:
                line = f.readline()
                if not line:
                    if once:
                        break
                    time.sleep(poll_interval)
                    continue

                line = line.strip()
                if not line:
                    continue

                values = next(csv.reader([line]))
                if len(values) != len(headers):
                    continue

                row = dict(zip(headers, values))
                key_msg, value_msg = build_messages(row)
                producer.send(topic, key=key_msg, value=value_msg)
                producer.flush()
                sent_count += 1
                print(
                    f"[KAFKA SENT #{sent_count}] order_id={row['order_id']} | "
                    f"{row['customer_name']} | {row['product']} | ${row['price']}"
                )
        except KeyboardInterrupt:
            print("\nStopped CSV producer.")
        finally:
            producer.flush()
            producer.close()
            print(f"Total records published to '{topic}': {sent_count}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Stream CSV rows to Kafka in real time for Debezium JDBC Sink")
    parser.add_argument("--csv", type=Path, default=CSV_PATH, help="Path to CSV file")
    parser.add_argument("--topic", default=TOPIC, help="Kafka topic name")
    parser.add_argument("--bootstrap-servers", default=BOOTSTRAP_SERVERS, help="Kafka bootstrap servers")
    parser.add_argument("--once", action="store_true", help="Publish existing CSV rows and exit")
    parser.add_argument("--poll-interval", type=float, default=0.5, help="Polling interval in seconds")
    args = parser.parse_args()

    stream_csv(args.csv, args.topic, args.bootstrap_servers, args.once, args.poll_interval)


if __name__ == "__main__":
    main()
