-- Clean, Rejected, and Reconciliation Audit tables for Raw -> Clean real-time pipeline
-- Target DB: localhost:5433 / kafka

CREATE TABLE IF NOT EXISTS public.clean_orders (
    order_id         INTEGER PRIMARY KEY,
    customer_name    TEXT NOT NULL,
    product          TEXT NOT NULL,
    quantity         INTEGER NOT NULL CHECK (quantity > 0),
    price            DOUBLE PRECISION NOT NULL CHECK (price > 0),
    status           TEXT NOT NULL,
    created_at_utc   TEXT NOT NULL,
    cleaned_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    cleaning_status  TEXT NOT NULL DEFAULT 'CLEANED',
    changes_applied  TEXT,
    raw_snapshot     JSONB
);

CREATE TABLE IF NOT EXISTS public.rejected_orders (
    id               SERIAL PRIMARY KEY,
    order_id         INTEGER,
    raw_payload      JSONB NOT NULL,
    rejection_reason TEXT NOT NULL,
    rejected_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS public.reconciliation_audit (
    id               SERIAL PRIMARY KEY,
    checked_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    raw_count        INTEGER NOT NULL,
    clean_count      INTEGER NOT NULL,
    rejected_count   INTEGER NOT NULL,
    discrepancy      INTEGER NOT NULL,
    status           TEXT NOT NULL
);

-- Extend LISTEN/NOTIFY so the live dashboard also gets instant pushes for clean & rejected tables
CREATE OR REPLACE FUNCTION public.notify_clean_change()
RETURNS TRIGGER AS $$
BEGIN
    PERFORM pg_notify(
        'order_events',
        json_build_object(
            'table', TG_TABLE_NAME,
            'op', TG_OP,
            'row', row_to_json(NEW)
        )::text
    );
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_clean_orders_notify ON public.clean_orders;
CREATE TRIGGER trg_clean_orders_notify
AFTER INSERT OR UPDATE ON public.clean_orders
FOR EACH ROW EXECUTE FUNCTION public.notify_clean_change();

DROP TRIGGER IF EXISTS trg_rejected_orders_notify ON public.rejected_orders;
CREATE TRIGGER trg_rejected_orders_notify
AFTER INSERT ON public.rejected_orders
FOR EACH ROW EXECUTE FUNCTION public.notify_clean_change();
