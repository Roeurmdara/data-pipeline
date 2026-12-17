import argparse
import csv
import random
import time
from datetime import datetime, timezone
from pathlib import Path

INPUT_DIR = Path(__file__).parent / "data" / "input"
STATE_FILE = Path(__file__).parent / "data" / ".last_order_id"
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
]

PRODUCTS = [
    ("MacBook Air M3", 1199.00),
    ("Laptop Pro 14", 1599.99),
    ("iPhone 16 Pro", 1099.00),
    ("iPad Air", 599.00),
    ("27-inch 4K Monitor", 399.00),
    ("Noise Cancelling Headphones", 249.99),
    ("Mechanical Keyboard", 89.00),
    ("Webcam 4K", 119.50),
    ("USB-C Docking Station", 79.00),
    ("External SSD 1TB", 109.99),
]

STATUSES = ["PENDING", "PAID", "SHIPPED", "DELIVERED"]
STATUS_WEIGHTS = [0.25, 0.40, 0.25, 0.10]


def load_next_id() -> int:
    if STATE_FILE.exists():
        try:
            return int(STATE_FILE.read_text(encoding="utf-8").strip()) + 1
        except ValueError:
            pass
    return 2001


def save_last_id(order_id: int) -> None:
    STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
    STATE_FILE.write_text(str(order_id), encoding="utf-8")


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


def write_batch(rows_per_file: int, next_id: int) -> tuple[Path, int]:
    INPUT_DIR.mkdir(parents=True, exist_ok=True)
    ts = datetime.now().strftime("%Y%m%d_%H%M%S_%f")[:-3]
    tmp_path = INPUT_DIR / f".orders_{ts}.tmp"
    final_path = INPUT_DIR / f"orders_{ts}.csv"

    rows = []
    for i in range(rows_per_file):
        rows.append(make_order(next_id + i))

    # Write atomically via temp file so NiFi GetFile never reads a half-written CSV
    with tmp_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=HEADERS)
        writer.writeheader()
        writer.writerows(rows)
    tmp_path.rename(final_path)

    last_id = next_id + rows_per_file - 1
    save_last_id(last_id)
    return final_path, last_id + 1


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Generate CSV order files in NiFi/data/input/ for the Apache NiFi demo"
    )
    parser.add_argument("--rows", type=int, default=5, help="Rows per CSV file (default: 5)")
    parser.add_argument("--batches", type=int, default=1, help="Number of CSV files to create (0 = infinite until Ctrl+C)")
    parser.add_argument("--interval", type=float, default=3.0, help="Seconds between CSV files when --batches != 1")
    args = parser.parse_args()

    next_id = load_next_id()
    label = "infinite (Ctrl+C to stop)" if args.batches == 0 else f"{args.batches} file(s)"
    print(f"Dropping {label} ({args.rows} rows/file) into {INPUT_DIR}")
    print("-" * 80)

    created = 0
    try:
        while args.batches == 0 or created < args.batches:
            start_id = next_id
            file_path, next_id = write_batch(args.rows, next_id)
            created += 1
            now = datetime.now().strftime("%H:%M:%S")
            progress = f"{created}/{args.batches}" if args.batches > 0 else f"#{created}"
            print(
                f"[{now}] [{progress}] Created {file_path.name} "
                f"(order_id {start_id}..{next_id - 1}, {args.rows} rows)"
            )
            if args.batches == 0 or created < args.batches:
                time.sleep(args.interval)
    except KeyboardInterrupt:
        print("\nStopped by user.")
    finally:
        print("-" * 80)
        print(f"Total CSV files dropped: {created}")


if __name__ == "__main__":
    main()
