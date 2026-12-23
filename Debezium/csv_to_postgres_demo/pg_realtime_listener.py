import argparse
import json
import select
from datetime import datetime

import psycopg2
import psycopg2.extensions


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Real-time PostgreSQL LISTEN/NOTIFY viewer (zero polling)"
    )
    parser.add_argument("--host", default="localhost")
    parser.add_argument("--port", type=int, default=5433)
    parser.add_argument("--dbname", default="kafka")
    parser.add_argument("--user", default="postgres")
    parser.add_argument("--password", default="1234")
    parser.add_argument("--channel", default="order_events")
    args = parser.parse_args()

    conn = psycopg2.connect(
        host=args.host,
        port=args.port,
        dbname=args.dbname,
        user=args.user,
        password=args.password,
    )
    conn.set_isolation_level(psycopg2.extensions.ISOLATION_LEVEL_AUTOCOMMIT)

    cur = conn.cursor()
    cur.execute(f"LISTEN {args.channel};")

    print(f"Connected to PostgreSQL {args.host}:{args.port}/{args.dbname}")
    print(f"Listening on channel '{args.channel}' (real-time push — zero polling, Ctrl+C to stop)...")
    print("-" * 110)

    count = 0
    try:
        while True:
            if select.select([conn], [], [], 5.0) == ([], [], []):
                continue
            conn.poll()
            while conn.notifies:
                notify = conn.notifies.pop(0)
                data = json.loads(notify.payload)
                table = data["table"]
                op = data["op"]
                row = data["row"]
                count += 1
                now = datetime.now().strftime("%H:%M:%S.%f")[:-3]
                source = "Kafka+Debezium" if table == "csv_orders" else "Apache NiFi"
                print(
                    f"[{now}] [#{count}] [{source:<14}] {op:<6} | "
                    f"order_id={row['order_id']} | {row['customer_name']:<14} | "
                    f"{row['product']:<27} x{row['quantity']} | ${float(row['price']):>8.2f} | {row['status']}"
                )
    except KeyboardInterrupt:
        print("\nStopped listener.")
    finally:
        cur.close()
        conn.close()
        print("-" * 110)
        print(f"Total real-time DB events received: {count}")


if __name__ == "__main__":
    main()
