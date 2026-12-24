import json
import sys
import urllib.request
from datetime import datetime
from pathlib import Path

import pandas as pd
import psycopg2
import streamlit as st
from kafka import KafkaConsumer, KafkaProducer, TopicPartition

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from config.env_loader import get_clean_db_config, get_raw_db_config, require_env  # noqa: E402

st.set_page_config(
    page_title="Real-time data pipeline dashboard",
    page_icon=":material/monitoring:",
    layout="wide",
)

RAW_DB = get_raw_db_config(in_docker=False)
CLEAN_DB = get_clean_db_config(in_docker=False)

KAFKA_BOOTSTRAP = require_env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = require_env("KAFKA_TOPIC_RAW", "csv_orders")
DLQ_TOPIC = require_env("KAFKA_TOPIC_DLQ", "csv_orders_dlq")
DEBEZIUM_STATUS_URL = f"{require_env('DEBEZIUM_URL', 'http://localhost:8083')}/connectors/csv-to-postgres-sink/status"


@st.cache_data(ttl=2, show_spinner=False)
def load_kpis() -> dict:
    raw_conn = psycopg2.connect(**RAW_DB)
    clean_conn = psycopg2.connect(**CLEAN_DB)
    try:
        with raw_conn.cursor() as cur:
            cur.execute("SELECT COUNT(*), MAX(order_id) FROM public.csv_orders;")
            raw_count, raw_latest = cur.fetchone()
        with clean_conn.cursor() as cur:
            cur.execute(
                "SELECT COUNT(*), COALESCE(SUM(price), 0), MAX(cleaned_at) FROM public.clean_orders;"
            )
            clean_count, total_rev, latest_cleaned = cur.fetchone()
            cur.execute("SELECT COUNT(*) FROM public.rejected_orders;")
            rejected_count = cur.fetchone()[0]
    finally:
        raw_conn.close()
        clean_conn.close()

    dlq_count = 0
    try:
        consumer = KafkaConsumer(bootstrap_servers=KAFKA_BOOTSTRAP, consumer_timeout_ms=800)
        try:
            if consumer.partitions_for_topic(DLQ_TOPIC):
                tp = TopicPartition(DLQ_TOPIC, 0)
                consumer.assign([tp])
                dlq_count = int(consumer.end_offsets([tp])[tp])
        finally:
            consumer.close()
    except Exception:
        dlq_count = -1

    debezium_state = "OFFLINE"
    try:
        with urllib.request.urlopen(DEBEZIUM_STATUS_URL, timeout=2) as resp:
            st_data = json.loads(resp.read().decode("utf-8"))
        c_st = st_data.get("connector", {}).get("state", "UNKNOWN")
        t_st = st_data.get("tasks", [{}])[0].get("state", "NONE")
        debezium_state = f"{c_st} / Task 0: {t_st}"
    except Exception:
        pass

    return {
        "raw_count": int(raw_count or 0),
        "raw_latest": raw_latest or 0,
        "clean_count": int(clean_count or 0),
        "total_revenue": float(total_rev or 0.0),
        "rejected_count": int(rejected_count or 0),
        "lag": max(0, int(raw_count or 0) - int(clean_count or 0) - int(rejected_count or 0)),
        "latest_cleaned": latest_cleaned.strftime("%H:%M:%S UTC") if latest_cleaned else "-",
        "dlq_count": dlq_count,
        "debezium_state": debezium_state,
    }


@st.cache_data(ttl=2, show_spinner=False)
def load_raw_orders(limit: int = 20) -> pd.DataFrame:
    conn = psycopg2.connect(**RAW_DB)
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT order_id, customer_name, product, quantity, price, status, created_at "
                "FROM public.csv_orders ORDER BY order_id DESC LIMIT %s;",
                (limit,),
            )
            cols = [d[0] for d in cur.description]
            return pd.DataFrame(cur.fetchall(), columns=cols)
    finally:
        conn.close()


@st.cache_data(ttl=2, show_spinner=False)
def load_clean_orders(limit: int = 25) -> pd.DataFrame:
    conn = psycopg2.connect(**CLEAN_DB)
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT order_id, customer_name, product, quantity, price, status, "
                "created_at_utc, to_char(cleaned_at AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS\"Z\"') AS cleaned_at, "
                "changes_applied, raw_snapshot "
                "FROM public.clean_orders ORDER BY order_id DESC LIMIT %s;",
                (limit,),
            )
            cols = [d[0] for d in cur.description]
            return pd.DataFrame(cur.fetchall(), columns=cols)
    finally:
        conn.close()


@st.cache_data(ttl=2, show_spinner=False)
def load_clean_aggregates() -> tuple[pd.DataFrame, pd.DataFrame]:
    conn = psycopg2.connect(**CLEAN_DB)
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT product, ROUND(SUM(price)::numeric, 2)::float AS revenue, SUM(quantity)::int AS units "
                "FROM public.clean_orders GROUP BY product ORDER BY revenue DESC LIMIT 8;"
            )
            prod_df = pd.DataFrame(cur.fetchall(), columns=["product", "revenue", "units"])
            cur.execute(
                "SELECT status, COUNT(*)::int AS orders, ROUND(SUM(price)::numeric, 2)::float AS revenue "
                "FROM public.clean_orders GROUP BY status ORDER BY orders DESC;"
            )
            status_df = pd.DataFrame(cur.fetchall(), columns=["status", "orders", "revenue"])
            return prod_df, status_df
    finally:
        conn.close()


@st.cache_data(ttl=2, show_spinner=False)
def load_rejected_and_audit(limit: int = 15) -> tuple[pd.DataFrame, pd.DataFrame]:
    conn = psycopg2.connect(**CLEAN_DB)
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT order_id, rejection_reason, raw_payload::text AS raw_payload, "
                "to_char(rejected_at AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS\"Z\"') AS rejected_at "
                "FROM public.rejected_orders ORDER BY id DESC LIMIT %s;",
                (limit,),
            )
            rej_df = pd.DataFrame(
                cur.fetchall(), columns=["order_id", "rejection_reason", "raw_payload", "rejected_at"]
            )
            cur.execute(
                "SELECT to_char(checked_at AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS\"Z\"') AS checked_at, "
                "raw_count, clean_count, rejected_count, discrepancy, status "
                "FROM public.reconciliation_audit ORDER BY id DESC LIMIT 10;"
            )
            audit_df = pd.DataFrame(
                cur.fetchall(),
                columns=["checked_at", "raw_count", "clean_count", "rejected_count", "discrepancy", "status"],
            )
            return rej_df, audit_df
    finally:
        conn.close()


@st.cache_data(ttl=3, show_spinner=False)
def load_dlq_messages(limit: int = 10) -> pd.DataFrame:
    cols = ["time", "offset", "exception", "bad_payload"]
    try:
        consumer = KafkaConsumer(bootstrap_servers=KAFKA_BOOTSTRAP, consumer_timeout_ms=800)
        try:
            if not consumer.partitions_for_topic(DLQ_TOPIC):
                return pd.DataFrame(columns=cols)
            tp = TopicPartition(DLQ_TOPIC, 0)
            consumer.assign([tp])
            end_offset = consumer.end_offsets([tp])[tp]
            consumer.seek(tp, max(0, end_offset - limit))
            rows = []
            for msg in consumer:
                headers = {
                    k: (v.decode("utf-8", errors="replace") if isinstance(v, bytes) else str(v))
                    for k, v in (msg.headers or [])
                }
                exc = headers.get("__connect.errors.exception.class.name", "ConnectError").split(".")[-1]
                emsg = headers.get("__connect.errors.exception.message", "Deserialization error")
                ts = (
                    datetime.fromtimestamp(msg.timestamp / 1000).strftime("%H:%M:%S")
                    if msg.timestamp
                    else "-"
                )
                rows.append(
                    {
                        "time": ts,
                        "offset": msg.offset,
                        "exception": f"{exc}: {emsg}",
                        "bad_payload": (msg.value or b"").decode("utf-8", errors="replace")[:180],
                    }
                )
                if msg.offset >= end_offset - 1:
                    break
            rows.reverse()
            return pd.DataFrame(rows, columns=cols)
        finally:
            consumer.close()
    except Exception:
        return pd.DataFrame(columns=cols)


def inject_bad_json_to_kafka() -> None:
    producer = KafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP)
    try:
        producer.send(KAFKA_TOPIC, key=b"bad-key", value=b"{BROKEN_JSON: order_id='CORRUPT', price=NaN}")
        producer.flush()
    finally:
        producer.close()


# Header bar
with st.container(horizontal=True, vertical_alignment="center"):
    st.title("Real-time data pipeline dashboard", anchor=False)
    auto_refresh = st.toggle("Live refresh (3s)", value=True, key="auto_refresh")

st.caption("CSV -> Apache Kafka -> Debezium -> Raw PostgreSQL (kafka) -> Python Cleaner -> Clean PostgreSQL (kaf_clean)")

stage = st.segmented_control(
    "Pipeline stage",
    [
        "1. Kafka & Raw Postgres",
        "2. Raw -> Clean diff",
        "3. Clean & Rejected analytics",
    ],
    default="1. Kafka & Raw Postgres",
    selection_mode="single",
    key="pipeline_stage",
    label_visibility="collapsed",
)


@st.fragment(run_every="3s" if auto_refresh else None)
def render_live_dashboard() -> None:
    try:
        kpis = load_kpis()
    except Exception as exc:
        st.error(f"Could not connect to PostgreSQL (localhost:5433): {exc}", title="Database connection error")
        return

    # KPI row
    with st.grid(6, gap="small"):
        st.metric("Raw rows (kafka)", f"{kpis['raw_count']:,}", border=True, height="stretch")
        st.metric("Clean rows (kaf_clean)", f"{kpis['clean_count']:,}", border=True, height="stretch")
        st.metric("Rejected rows", f"{kpis['rejected_count']:,}", border=True, height="stretch")
        dlq_display = f"{kpis['dlq_count']:,}" if kpis["dlq_count"] >= 0 else "Offline"
        st.metric("Kafka DLQ errors", dlq_display, border=True, height="stretch")
        st.metric("Cleaning lag", f"{kpis['lag']:,}", border=True, height="stretch")
        st.metric("Clean revenue", f"${kpis['total_revenue']:,.2f}", border=True, height="stretch")

    with st.container(horizontal=True, vertical_alignment="center"):
        st.caption(
            f"Debezium sink: **{kpis['debezium_state']}**  |  Latest `cleaned_at`: **{kpis['latest_cleaned']}**"
        )
        if st.button(
            "Simulate bad JSON (DLQ)",
            icon=":material/bug_report:",
            type="secondary",
            key="btn_sim_dlq",
        ):
            try:
                inject_bad_json_to_kafka()
                st.toast("Sent corrupted JSON to csv_orders -> check DLQ table.")
            except Exception as exc:
                st.error(f"Kafka send failed: {exc}", title="Kafka producer error")

    if stage == "1. Kafka & Raw Postgres":
        col_raw, col_dlq = st.columns([3, 2])
        with col_raw:
            with st.container(border=True):
                with st.container(horizontal=True, vertical_alignment="center"):
                    st.subheader("Raw PostgreSQL (`kafka.public.csv_orders`)", anchor=False)
                    with st.popover("SQL", icon=":material/data_object:"):
                        st.code(
                            "SELECT order_id, customer_name, product, quantity, price, status, created_at\n"
                            "FROM public.csv_orders ORDER BY order_id DESC LIMIT 20;",
                            language="sql",
                        )
                raw_df = load_raw_orders(20)
                st.dataframe(
                    raw_df,
                    hide_index=True,
                    column_config={
                        "price": st.column_config.NumberColumn("Price", format="$%.2f"),
                    },
                    alt="Latest 20 raw order rows ingested from Kafka into PostgreSQL",
                )

        with col_dlq:
            with st.container(border=True):
                st.subheader("Dead Letter Queue (`csv_orders_dlq`)", anchor=False)
                dlq_df = load_dlq_messages(10)
                if dlq_df.empty:
                    st.info("No DLQ error messages found.", title="Clean DLQ")
                else:
                    st.dataframe(
                        dlq_df,
                        hide_index=True,
                        alt="Recent corrupted Kafka messages captured in csv_orders_dlq",
                    )

    elif stage == "2. Raw -> Clean diff":
        with st.container(border=True):
            st.subheader("Before vs. after cleaning transformation", anchor=False)
            st.caption("Compares raw messy fields from `kafka.public.csv_orders` against validated rows in `kaf_clean.public.clean_orders`.")
            clean_df = load_clean_orders(15)
            diff_rows = []
            for rec in clean_df.itertuples():
                snap = rec.raw_snapshot if isinstance(rec.raw_snapshot, dict) else {}
                diff_rows.append(
                    {
                        "order_id": rec.order_id,
                        "raw_customer": repr(snap.get("customer_name", "")),
                        "clean_customer": rec.customer_name,
                        "raw_status": repr(snap.get("status", "")),
                        "clean_status": rec.status,
                        "raw_timestamp": str(snap.get("created_at", "")),
                        "clean_utc_iso": rec.created_at_utc,
                        "changes_applied": rec.changes_applied,
                    }
                )
            st.dataframe(
                pd.DataFrame(diff_rows),
                hide_index=True,
                alt="Side-by-side comparison of raw order fields before and after Python cleaning",
            )

    else:
        prod_df, status_df = load_clean_aggregates()
        c1, c2 = st.columns(2)
        with c1:
            with st.container(border=True):
                st.subheader("Clean revenue by product", anchor=False)
                st.echarts_chart(
                    {
                        "tooltip": {"trigger": "axis", "valueFormatter": "dollar"},
                        "dataset": {"source": prod_df},
                        "xAxis": {"type": "category", "axisLabel": {"rotate": 20}},
                        "yAxis": {"type": "value"},
                        "series": [
                            {
                                "type": "bar",
                                "encode": {"x": "product", "y": "revenue"},
                            }
                        ],
                    },
                    height=300,
                    alt="Clean revenue grouped by top products from kaf_clean",
                )
        with c2:
            with st.container(border=True):
                st.subheader("Clean orders by status", anchor=False)
                st.echarts_chart(
                    {
                        "tooltip": {"trigger": "item"},
                        "legend": {"bottom": 0},
                        "dataset": {"source": status_df},
                        "series": [
                            {
                                "type": "pie",
                                "radius": ["42%", "70%"],
                                "encode": {"itemName": "status", "value": "orders"},
                            }
                        ],
                    },
                    height=300,
                    alt="Distribution of validated clean orders by status",
                )

        with st.container(border=True):
            st.subheader("Clean PostgreSQL (`kaf_clean.public.clean_orders`)", anchor=False)
            clean_df = load_clean_orders(20).drop(columns=["raw_snapshot"], errors="ignore")
            clean_df["status_badge"] = clean_df["status"].apply(lambda s: [s])
            st.dataframe(
                clean_df.drop(columns=["status"]),
                hide_index=True,
                column_config={
                    "price": st.column_config.NumberColumn("Price", format="$%.2f"),
                    "status_badge": st.column_config.MultiselectColumn(
                        "Status",
                        options=["PAID", "PENDING", "SHIPPED", "DELIVERED"],
                        color="auto",
                    ),
                },
                alt="Latest 20 validated and cleaned order rows in kaf_clean",
            )

        rej_df, audit_df = load_rejected_and_audit(10)
        r1, r2 = st.columns(2)
        with r1:
            with st.container(border=True):
                st.subheader("Quarantined rows (`kaf_clean.public.rejected_orders`)", anchor=False)
                st.dataframe(
                    rej_df,
                    hide_index=True,
                    alt="Invalid order rows quarantined with rejection reasons",
                )
        with r2:
            with st.container(border=True):
                st.subheader("Airflow reconciliation audit (`reconciliation_audit`)", anchor=False)
                st.dataframe(
                    audit_df,
                    hide_index=True,
                    alt="Hourly and 15-minute Raw versus Clean reconciliation audit snapshots from Airflow",
                )


render_live_dashboard()
