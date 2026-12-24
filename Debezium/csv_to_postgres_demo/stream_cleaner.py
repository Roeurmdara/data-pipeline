import json
import logging
import select
import signal
import sys
from datetime import datetime, timezone
from pathlib import Path

import psycopg2
import psycopg2.extensions

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from config.env_loader import get_clean_db_config, get_raw_db_config  # noqa: E402

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("stream_cleaner")

RAW_DB_CONFIG = get_raw_db_config(in_docker=False)
CLEAN_DB_CONFIG = get_clean_db_config(in_docker=False)

VALID_STATUSES = {"PENDING", "PAID", "SHIPPED", "DELIVERED"}
running = True


def _handle_signal(signum, frame):
    global running
    log.info("Received signal %s. Stopping stream_cleaner gracefully...", signum)
    running = False


def normalize_timestamp(raw_ts: str | None) -> tuple[str, bool]:
    if not raw_ts or not str(raw_ts).strip():
        return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), True
    s = str(raw_ts).strip()
    for fmt in ("%Y-%m-%dT%H:%M:%SZ", "%Y-%m-%d %H:%M:%S", "%Y/%m/%d %H:%M:%S"):
        try:
            dt = datetime.strptime(s, fmt).replace(tzinfo=timezone.utc)
            iso = dt.strftime("%Y-%m-%dT%H:%M:%SZ")
            return iso, (iso != raw_ts)
        except ValueError:
            continue
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), True


def clean_row(raw: dict) -> tuple[dict | None, str | None]:
    """Return (cleaned_dict, None) if valid, or (None, rejection_reason) if invalid."""
    changes: list[str] = []

    try:
        order_id = int(raw.get("order_id"))
        if order_id <= 0:
            return None, f"Invalid order_id ({order_id} <= 0)"
    except (TypeError, ValueError):
        return None, f"Null or non-integer order_id: {raw.get('order_id')!r}"

    raw_customer = str(raw.get("customer_name") or "")
    customer = " ".join(raw_customer.strip().split()).title()
    if not customer:
        return None, "Missing customer_name"
    if customer != raw_customer:
        changes.append("trimmed & Title-Cased customer_name")

    raw_product = str(raw.get("product") or "")
    product = " ".join(raw_product.strip().split())
    if not product:
        return None, "Missing product"
    if product != raw_product:
        changes.append("trimmed product")

    try:
        quantity = int(raw.get("quantity"))
        if quantity <= 0:
            return None, f"Invalid quantity ({quantity} <= 0)"
    except (TypeError, ValueError):
        return None, f"Invalid quantity: {raw.get('quantity')!r}"

    try:
        price = round(float(raw.get("price")), 2)
        if price <= 0:
            return None, f"Invalid price ({price} <= 0)"
    except (TypeError, ValueError):
        return None, f"Invalid price: {raw.get('price')!r}"

    raw_status = str(raw.get("status") or "")
    status = raw_status.strip().upper()
    if status not in VALID_STATUSES:
        return None, f"Invalid status '{status}' (expected one of {sorted(VALID_STATUSES)})"
    if status != raw_status:
        changes.append("trimmed & uppercased status")

    created_iso, ts_changed = normalize_timestamp(raw.get("created_at"))
    if ts_changed:
        changes.append("standardized created_at to UTC ISO-8601")

    cleaned = {
        "order_id": order_id,
        "customer_name": customer,
        "product": product,
        "quantity": quantity,
        "price": price,
        "status": status,
        "created_at_utc": created_iso,
        "cleaning_status": "CLEANED" if changes else "VALID_AS_IS",
        "changes_applied": ", ".join(changes) if changes else "no changes needed",
        "raw_snapshot": json.dumps(raw),
    }
    return cleaned, None


def persist_record(write_conn, raw: dict) -> None:
    cleaned, reason = clean_row(raw)
    with write_conn.cursor() as cur:
        if cleaned is not None:
            cur.execute(
                """
                INSERT INTO public.clean_orders
                    (order_id, customer_name, product, quantity, price, status,
                     created_at_utc, cleaned_at, cleaning_status, changes_applied, raw_snapshot)
                VALUES
                    (%(order_id)s, %(customer_name)s, %(product)s, %(quantity)s, %(price)s, %(status)s,
                     %(created_at_utc)s, NOW(), %(cleaning_status)s, %(changes_applied)s, %(raw_snapshot)s::jsonb)
                ON CONFLICT (order_id) DO UPDATE SET
                    customer_name   = EXCLUDED.customer_name,
                    product         = EXCLUDED.product,
                    quantity        = EXCLUDED.quantity,
                    price           = EXCLUDED.price,
                    status          = EXCLUDED.status,
                    created_at_utc  = EXCLUDED.created_at_utc,
                    cleaned_at      = NOW(),
                    cleaning_status = EXCLUDED.cleaning_status,
                    changes_applied = EXCLUDED.changes_applied,
                    raw_snapshot    = EXCLUDED.raw_snapshot;
                """,
                cleaned,
            )
            log.info(
                "[CLEANED] order_id=%d | %s | %s | $%.2f | %s (%s)",
                cleaned["order_id"],
                cleaned["customer_name"],
                cleaned["product"],
                cleaned["price"],
                cleaned["status"],
                cleaned["changes_applied"],
            )
        else:
            order_id = None
            try:
                order_id = int(raw.get("order_id"))
            except (TypeError, ValueError):
                pass
            cur.execute(
                """
                INSERT INTO public.rejected_orders (order_id, raw_payload, rejection_reason)
                VALUES (%s, %s::jsonb, %s);
                """,
                (order_id, json.dumps(raw), reason),
            )
            log.warning("[REJECTED] order_id=%s | reason=%s", order_id, reason)
    write_conn.commit()


def backfill_uncleaned(raw_conn, clean_conn) -> int:
    """Clean any existing rows in kafka.public.csv_orders not yet in kaf_clean.public.clean_orders or rejected_orders."""
    with clean_conn.cursor() as cur:
        cur.execute("SELECT order_id FROM public.clean_orders UNION SELECT order_id FROM public.rejected_orders WHERE order_id IS NOT NULL;")
        already_done = {r[0] for r in cur.fetchall()}

    with raw_conn.cursor() as cur:
        cur.execute(
            "SELECT order_id, customer_name, product, quantity, price, status, created_at FROM public.csv_orders ORDER BY order_id ASC;"
        )
        cols = [d[0] for d in cur.description]
        rows = [dict(zip(cols, rec)) for rec in cur.fetchall() if rec[0] not in already_done]

    if not rows:
        return 0

    log.info("Backfilling %d uncleaned raw rows from kafka.public.csv_orders -> kaf_clean...", len(rows))
    for raw in rows:
        cleaned, reason = clean_row(raw)
        with clean_conn.cursor() as cur:
            if cleaned is not None:
                cur.execute(
                    """
                    INSERT INTO public.clean_orders
                        (order_id, customer_name, product, quantity, price, status,
                         created_at_utc, cleaned_at, cleaning_status, changes_applied, raw_snapshot)
                    VALUES
                        (%(order_id)s, %(customer_name)s, %(product)s, %(quantity)s, %(price)s, %(status)s,
                         %(created_at_utc)s, NOW(), %(cleaning_status)s, %(changes_applied)s, %(raw_snapshot)s::jsonb)
                    ON CONFLICT (order_id) DO NOTHING;
                    """,
                    cleaned,
                )
            else:
                cur.execute(
                    "INSERT INTO public.rejected_orders (order_id, raw_payload, rejection_reason) VALUES (%s, %s::jsonb, %s);",
                    (raw.get("order_id"), json.dumps(raw), reason),
                )
    clean_conn.commit()
    log.info("Backfill complete (%d rows written to kaf_clean).", len(rows))
    return len(rows)


def main() -> None:
    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    raw_conn = psycopg2.connect(**RAW_DB_CONFIG)
    clean_conn = psycopg2.connect(**CLEAN_DB_CONFIG)
    listen_conn = psycopg2.connect(**RAW_DB_CONFIG)
    listen_conn.set_isolation_level(psycopg2.extensions.ISOLATION_LEVEL_AUTOCOMMIT)

    try:
        backfill_uncleaned(raw_conn, clean_conn)

        cur = listen_conn.cursor()
        cur.execute("LISTEN order_events;")
        log.info("Listening on kafka.public.csv_orders -> writing clean rows to kaf_clean...")

        while running:
            if select.select([listen_conn], [], [], 1.0) == ([], [], []):
                continue
            listen_conn.poll()
            while listen_conn.notifies:
                notify = listen_conn.notifies.pop(0)
                try:
                    event = json.loads(notify.payload)
                    if event.get("table") == "csv_orders":
                        persist_record(clean_conn, event["row"])
                except Exception as exc:
                    log.error("Error processing event: %s", exc)
    finally:
        listen_conn.close()
        clean_conn.close()
        raw_conn.close()
        log.info("stream_cleaner stopped cleanly.")


if __name__ == "__main__":
    main()
