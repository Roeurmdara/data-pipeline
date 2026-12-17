import argparse
import csv
import random
import time
from datetime import datetime, timezone
from pathlib import Path

CSV_PATH = Path(__file__).parent / "orders.csv"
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
]

PRODUCTS = [
    ("Laptop Pro 14", 1299.99),
    ("Wireless Mouse", 29.50),
    ("Mechanical Keyboard", 89.00),
    ("27-inch 4K Monitor", 399.00),
    ("USB-C Hub", 45.00),
    ("Noise Cancelling Headphones", 249.99),
    ("Webcam HD", 69.50),
]

STATUSES = ["PENDING", "PAID", "SHIPPED", "DELIVERED"]


def make_row(order_id: int) -> dict:
    product, unit_price = random.choice(PRODUCTS)
    quantity = random.randint(1, 5)
    return {
        "order_id": order_id,
        "customer_name": random.choice(CUSTOMERS),
        "product": product,
        "quantity": quantity,
        "price": round(unit_price * quantity, 2),
        "status": random.choice(STATUSES),
        "created_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
    }


def get_next_order_id(path: Path) -> int:
    if not path.exists() or path.stat().st_size == 0:
        return 1001
    last_id = 1000
    with path.open("r", newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            try:
                last_id = max(last_id, int(row["order_id"]))
            except (KeyError, ValueError):
                pass
    return last_id + 1


def generate_initial(count: int, overwrite: bool) -> None:
    if overwrite or not CSV_PATH.exists():
        with CSV_PATH.open("w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=HEADERS)
            writer.writeheader()
            for i in range(count):
                row = make_row(1001 + i)
                writer.writerow(row)
        print(f"Generated {count} initial rows in {CSV_PATH}")
    else:
        print(f"{CSV_PATH} already exists (use --overwrite to reset).")


def append_live(count: int, interval: float) -> None:
    if not CSV_PATH.exists():
        generate_initial(0, overwrite=True)

    next_id = get_next_order_id(CSV_PATH)
    print(f"Appending {count} live rows to {CSV_PATH} every {interval}s...")
    for i in range(count):
        row = make_row(next_id + i)
        with CSV_PATH.open("a", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=HEADERS)
            writer.writerow(row)
            f.flush()
        print(f"[CSV APPENDED] order_id={row['order_id']} | {row['customer_name']} | {row['product']} x{row['quantity']} (${row['price']})")
        if i < count - 1:
            time.sleep(interval)


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate or stream sample orders into orders.csv")
    parser.add_argument("--count", type=int, default=10, help="Number of rows to generate or append")
    parser.add_argument("--overwrite", action="store_true", help="Overwrite existing orders.csv")
    parser.add_argument("--live", action="store_true", help="Append rows one-by-one to simulate real-time CSV updates")
    parser.add_argument("--interval", type=float, default=2.0, help="Seconds between live appends")
    args = parser.parse_args()

    if args.live:
        append_live(args.count, args.interval)
    else:
        generate_initial(args.count, args.overwrite)


if __name__ == "__main__":
    main()
