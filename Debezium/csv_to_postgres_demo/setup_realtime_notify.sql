-- Real-time push trigger for PostgreSQL (LISTEN / NOTIFY)
-- Fires on every INSERT or UPDATE from Kafka+Debezium (csv_orders) or Apache NiFi (nifi_orders)

CREATE OR REPLACE FUNCTION public.notify_order_change()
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

DROP TRIGGER IF EXISTS trg_csv_orders_notify ON public.csv_orders;
CREATE TRIGGER trg_csv_orders_notify
AFTER INSERT OR UPDATE ON public.csv_orders
FOR EACH ROW EXECUTE FUNCTION public.notify_order_change();

DROP TRIGGER IF EXISTS trg_nifi_orders_notify ON public.nifi_orders;
CREATE TRIGGER trg_nifi_orders_notify
AFTER INSERT OR UPDATE ON public.nifi_orders
FOR EACH ROW EXECUTE FUNCTION public.notify_order_change();
