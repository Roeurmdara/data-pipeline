CREATE TABLE IF NOT EXISTS public.nifi_orders (
    order_id      INTEGER PRIMARY KEY,
    customer_name TEXT,
    product       TEXT,
    quantity      INTEGER,
    price         DOUBLE PRECISION,
    status        TEXT,
    created_at    TEXT
);
