import argparse
import csv
import json
import logging
import random
import signal
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from kafka import KafkaProducer

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from config.env_loader import require_env  # noqa: E402

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("stream_csv_10s")

CSV_PATH = Path(__file__).parent / "orders.csv"
TOPIC = require_env("KAFKA_TOPIC_RAW", "csv_orders")
BOOTSTRAP_SERVERS = require_env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
HEADERS = ["order_id", "customer_name", "product", "quantity", "price", "status", "created_at"]

CUSTOMERS = [
    "  sokha chan  ",
    "dara roeurm",
    "  BOPHA KIM ",
    "vanna lim  ",
    "Sovann Meas",
    "  nita sok",
    "Rithy Keo",
    "  maly heng  ",
    "piseth ouk",
    "  sreyneang tep ",
]

PRODUCTS = [
    ("  MacBook Air M3 ", 1199.00),
    ("Laptop Pro 14", 1599.99),
    ("  iPhone 16 Pro", 1099.00),
    ("iPad Air  ", 599.00),
    ("27-inch 4K Monitor", 399.00),
    ("Noise Cancelling Headphones", 249.99),
    ("  Mechanical Keyboard ", 89.00),
    ("Webcam 4K", 119.50),
    ("USB-C Docking Station", 79.00),
    ("External SSD 1TB", 109.99),
]

MESSY_STATUSES = ["  paid ", "pending", "Shipped ", "DELIVERED", " paid", "  SHIPPED"]

KEY_SCHEMA = {
    "type": "struct",
    "optional": False,
    "name": "csv_orders.Key",
    "fields": [{"field": "order_id", "type": "int32", "optional": False}],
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

running = True


def _handle_signal(signum, frame):
    global running
    log.info("Received stop signal (%s). Shutting down gracefully...", signum)
    running = False


def get_next_order_id(path: Path) -> int:
    if not path.exists() or path.stat().st_size == 0:
        with path.open("w", newline="", encoding="utf-8") as f:
            csv.DictWriter(f, fieldnames=HEADERS).writeheader()
        return 1001
    last_id = 1000
    with path.open("r", newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            try:
                last_id = max(last_id, int(row["order_id"]))
            except (KeyError, ValueError):
                pass
    return last_id + 1


def make_order(order_id: int, inject_invalid: bool = False) -> dict:
    product, unit_price = random.choice(PRODUCTS)
    quantity = random.choices([1, 2, 3, 4], weights=[0.55, 0.25, 0.12, 0.08], k=1)[0]
    price = round(unit_price * quantity, 2)
    status = random.choice(MESSY_STATUSES)
    customer = random.choice(CUSTOMERS)

    if inject_invalid:
        defect = random.choice(["negative_price", "zero_qty", "bad_status"])
        if defect == "negative_price":
            price = -round(random.uniform(10, 200), 2)
        elif defect == "zero_qty":
            quantity = 0
        else:
            status = "INVALID_STATUS"

    return {
        "order_id": order_id,
        "customer_name": customer,
        "product": product,
        "quantity": quantity,
        "price": price,
        "status": status,
        "created_at": datetime.now(timezone.utc).strftime("%Y/%m/%d %H:%M:%S"),
    }


def main() -> None:
    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    parser = argparse.ArgumentParser(
        description="Publish messy/realistic CSV orders every 10s to Kafka (with optional DLQ error injection)"
    )
    parser.add_argument("--interval", type=float, default=10.0, help="Seconds between events (default: 10.0)")
    parser.add_argument("--count", type=int, default=0, help="Events to publish (0 = infinite)")
    parser.add_argument("--invalid-rate", type=float, default=0.18, help="Probability of business-rule invalid row (for rejected_orders)")
    parser.add_argument("--dlq-every", type=int, default=0, help="Inject a corrupted JSON message every N events (0 = off)")
    parser.add_argument("--topic", default=TOPIC)
    parser.add_argument("--bootstrap-servers", default=BOOTSTRAP_SERVERS)
    args = parser.parse_args()

    producer = KafkaProducer(bootstrap_servers=args.bootstrap_servers)
    next_id = get_next_order_id(CSV_PATH)
    sent = 0

    log.info("Starting 10s CSV producer -> Kafka topic '%s' (interval=%ss)", args.topic, args.interval)
    try:
        while running and (args.count == 0 or sent < args.count):
            sent += 1
            if args.dlq_every > 0 and sent % args.dlq_every == 0:
                producer.send(
                    args.topic,
                    key=b"bad-key",
                    value=b"{BROKEN_JSON: order_id='CORRUPT', price=NaN}",
                )
                producer.flush()
                log.warning("[#%d] Injected malformed JSON -> expected in csv_orders_dlq", sent)
            else:
                is_bad_biz = random.random() < args.invalid_rate
                row = make_order(next_id, inject_invalid=is_bad_biz)
                next_id += 1

                with CSV_PATH.open("a", newline="", encoding="utf-8") as f:
                    csv.DictWriter(f, fieldnames=HEADERS).writerow(row)
                    f.flush()

                key_bytes = json.dumps({"schema": KEY_SCHEMA, "payload": {"order_id": row["order_id"]}}).encode("utf-8")
                val_bytes = json.dumps({"schema": VALUE_SCHEMA, "payload": row}).encode("utf-8")
                producer.send(args.topic, key=key_bytes, value=val_bytes)
                producer.flush()

                tag = "INVALID-BIZ" if is_bad_biz else "RAW-MESSY"
                log.info(
                    "[#%d] [%s] order_id=%d | customer=%r | qty=%d | price=%.2f | status=%r",
                    sent, tag, row["order_id"], row["customer_name"], row["quantity"], row["price"], row["status"],
                )

            sleep_left = args.interval
            while running and sleep_left > 0 and (args.count == 0 or sent < args.count):
                step = min(0.5, sleep_left)
                time.sleep(step)
                sleep_left -= step
    finally:
        producer.flush()
        producer.close()
        log.info("Producer stopped cleanly. Total events published: %d", sent)


if __name__ == "__main__":
    main()
