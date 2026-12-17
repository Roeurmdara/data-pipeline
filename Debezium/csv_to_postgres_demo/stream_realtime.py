import argparse
import csv
import json
import random
import time
from datetime import datetime, timezone
from pathlib import Path

from kafka import KafkaProducer

CSV_PATH = Path(__file__).parent / "orders.csv"
TOPIC = "csv_orders"
BOOTSTRAP_SERVERS = "localhost:9092"
HEADERS = ["order_id", "customer_name", "product", "quantity", "price", "status", "created_at"]

CUSTOMERS = [
    "Sokha Chan",
    "Dara Roeurm",
    "Bopha Kim",
    "Vanna Lim",
    "Sovann Meas",
    "Nita Sok",
    "Rithy Keo",
    "Maly Heng",
    "Piseth Ouk",
    "Sreyneang Tep",
    "Channara Noun",
    "Kosal Pich",
    "Lina Chhim",
    "Visal Seng",
]

PRODUCTS = [
    ("MacBook Air M3", 1199.00),
    ("Laptop Pro 14", 1599.99),
    ("iPhone 16 Pro", 1099.00),
    ("iPad Air", 599.00),
    ("27-inch 4K Monitor", 399.00),
    ("Noise Cancelling Headphones", 249.99),
    ("Mechanical Keyboard", 89.00),
    ("Ergonomic Standing Desk", 449.00),
    ("Webcam 4K", 119.50),
    ("USB-C Docking Station", 79.00),
    ("Wireless Mouse", 29.50),
    ("External SSD 1TB", 109.99),
]

STATUSES = ["PENDING", "PAID", "SHIPPED", "DELIVERED"]
STATUS_WEIGHTS = [0.25, 0.40, 0.25, 0.10]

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


def get_next_order_id(path: Path) -> int:
    if not path.exists() or path.stat().st_size == 0:
        with path.open("w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=HEADERS)
            writer.writeheader()
        return 1001

    last_id = 1000
    with path.open("r", newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            try:
                last_id = max(last_id, int(row["order_id"]))
            except (KeyError, ValueError):
                pass
    return last_id + 1


def make_order(order_id: int) -> dict:
    product, unit_price = random.choice(PRODUCTS)
    quantity = random.choices([1, 2, 3, 4], weights=[0.55, 0.25, 0.12, 0.08], k=1)[0]
    status = random.choices(STATUSES, weights=STATUS_WEIGHTS, k=1)[0]
    return {
        "order_id": order_id,
        "customer_name": random.choice(CUSTOMERS),
        "product": product,
        "quantity": quantity,
        "price": round(unit_price * quantity, 2),
        "status": status,
        "created_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
    }


def to_connect_messages(row: dict) -> tuple[dict, dict]:
    return (
        {"schema": KEY_SCHEMA, "payload": {"order_id": row["order_id"]}},
        {"schema": VALUE_SCHEMA, "payload": row},
    )


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Stream realistic orders at 1 row/sec into orders.csv -> Kafka -> Debezium -> PostgreSQL"
    )
    parser.add_argument("--interval", type=float, default=1.0, help="Seconds between rows (default: 1.0)")
    parser.add_argument("--count", type=int, default=0, help="Number of rows to stream (0 = run forever until Ctrl+C)")
    parser.add_argument("--csv", type=Path, default=CSV_PATH, help="Path to CSV file")
    parser.add_argument("--topic", default=TOPIC, help="Kafka topic")
    parser.add_argument("--bootstrap-servers", default=BOOTSTRAP_SERVERS, help="Kafka bootstrap servers")
    args = parser.parse_args()

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap_servers,
        key_serializer=lambda v: json.dumps(v).encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    next_id = get_next_order_id(args.csv)
    limit_label = "infinite (Ctrl+C to stop)" if args.count == 0 else f"{args.count} rows"
    print(f"Streaming {limit_label} at 1 row every {args.interval}s")
    print(f"Pipeline: {args.csv.name} -> Kafka ({args.topic}) -> Debezium JDBC Sink -> Postgres (localhost:5433/kafka)")
    print("-" * 95)

    sent = 0
    try:
        while args.count == 0 or sent < args.count:
            row = make_order(next_id)
            next_id += 1

            with args.csv.open("a", newline="", encoding="utf-8") as f:
                writer = csv.DictWriter(f, fieldnames=HEADERS)
                writer.writerow(row)
                f.flush()

            key_msg, value_msg = to_connect_messages(row)
            producer.send(args.topic, key=key_msg, value=value_msg)
            producer.flush()

            sent += 1
            now_str = datetime.now().strftime("%H:%M:%S")
            progress = f"{sent}/{args.count}" if args.count > 0 else f"#{sent}"
            print(
                f"[{now_str}] [{progress}] order_id={row['order_id']} | "
                f"{row['customer_name']:<14} | {row['product']:<27} x{row['quantity']} | "
                f"${row['price']:>8.2f} | {row['status']}"
            )

            if args.count == 0 or sent < args.count:
                time.sleep(args.interval)
    except KeyboardInterrupt:
        print("\nStopped by user.")
    finally:
        producer.flush()
        producer.close()
        print("-" * 95)
        print(f"Done. Total rows streamed: {sent}")


if __name__ == "__main__":
    main()
