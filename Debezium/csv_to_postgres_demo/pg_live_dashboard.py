import json
import select
import sys
import urllib.request
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse

import psycopg2
import psycopg2.extensions
from kafka import KafkaConsumer, KafkaProducer, TopicPartition

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from config.env_loader import get_clean_db_config, get_raw_db_config, require_env  # noqa: E402

RAW_DB_CONFIG = get_raw_db_config(in_docker=False)
CLEAN_DB_CONFIG = get_clean_db_config(in_docker=False)

KAFKA_BOOTSTRAP = require_env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = require_env("KAFKA_TOPIC_RAW", "csv_orders")
DLQ_TOPIC = require_env("KAFKA_TOPIC_DLQ", "csv_orders_dlq")
DEBEZIUM_STATUS_URL = f"{require_env('DEBEZIUM_URL', 'http://localhost:8083')}/connectors/csv-to-postgres-sink/status"

HTML_PAGE = """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Real-Time Data Pipeline: Raw → Clean Live Dashboard</title>
  <style>
    :root {
      --bg: #0b1120; --card: #131c31; --card2: #0f172a; --border: #24324d;
      --text: #f1f5f9; --muted: #94a3b8; --accent: #38bdf8;
      --green: #22c55e; --amber: #f59e0b; --purple: #a78bfa; --red: #ef4444;
    }
    * { box-sizing: border-box; font-family: ui-sans-serif, system-ui, -apple-system, Segoe UI, Roboto, sans-serif; }
    body { margin: 0; padding: 18px 24px; background: var(--bg); color: var(--text); }
    header { display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 12px; margin-bottom: 14px; }
    h1 { margin: 0; font-size: 19px; font-weight: 700; display: flex; align-items: center; gap: 10px; }
    .badge { display: inline-flex; align-items: center; gap: 6px; padding: 4px 10px; border-radius: 999px; font-size: 12px; font-weight: 600; background: rgba(34,197,94,0.14); color: var(--green); border: 1px solid rgba(34,197,94,0.35); }
    .badge.blue { background: rgba(56,189,248,0.14); color: var(--accent); border-color: rgba(56,189,248,0.35); }
    .badge.red { background: rgba(239,68,68,0.16); color: #f87171; border-color: rgba(239,68,68,0.4); }
    .dot { width: 8px; height: 8px; border-radius: 50%; background: currentColor; animation: pulse 1.2s infinite; }
    @keyframes pulse { 0%, 100% { opacity: 1; } 50% { opacity: 0.3; } }
    .actions { display: flex; gap: 8px; flex-wrap: wrap; }
    .btn-err { padding: 7px 13px; border-radius: 8px; border: 1px solid rgba(239,68,68,0.5); background: rgba(239,68,68,0.18); color: #fca5a5; cursor: pointer; font-weight: 700; font-size: 12px; }
    .btn-err:hover { background: rgba(239,68,68,0.35); color: #fff; }
    .kpis { display: grid; grid-template-columns: repeat(auto-fit, minmax(150px, 1fr)); gap: 10px; margin-bottom: 14px; }
    .kpi { background: var(--card); border: 1px solid var(--border); border-radius: 10px; padding: 11px 14px; }
    .kpi-label { font-size: 11px; color: var(--muted); text-transform: uppercase; letter-spacing: 0.05em; }
    .kpi-value { font-size: 22px; font-weight: 700; margin-top: 3px; }
    .tabs { display: flex; gap: 8px; margin-bottom: 14px; border-bottom: 1px solid var(--border); padding-bottom: 10px; flex-wrap: wrap; }
    .tab { padding: 8px 16px; border-radius: 8px; border: 1px solid var(--border); background: var(--card); color: var(--muted); cursor: pointer; font-weight: 600; font-size: 13px; }
    .tab.active { background: var(--accent); color: #0b1120; border-color: var(--accent); }
    .stage { display: none; }
    .stage.active { display: block; }
    .grid2 { display: grid; grid-template-columns: 1fr 1fr; gap: 16px; margin-bottom: 16px; }
    @media (max-width: 1100px) { .grid2 { grid-template-columns: 1fr; } }
    .panel { background: var(--card); border: 1px solid var(--border); border-radius: 12px; padding: 14px 16px; margin-bottom: 14px; }
    .panel.err { border-color: rgba(239,68,68,0.45); }
    .panel-head { display: flex; justify-content: space-between; align-items: center; margin-bottom: 10px; flex-wrap: wrap; gap: 8px; }
    .panel-title { font-size: 15px; font-weight: 700; display: flex; align-items: center; gap: 8px; }
    .table-wrap { border: 1px solid var(--border); border-radius: 8px; overflow-x: auto; }
    table { width: 100%; border-collapse: collapse; font-size: 13px; }
    th { text-align: left; padding: 8px 10px; background: var(--card2); color: var(--muted); font-size: 11px; text-transform: uppercase; letter-spacing: 0.04em; border-bottom: 1px solid var(--border); }
    td { padding: 8px 10px; border-bottom: 1px solid rgba(36,50,77,0.7); vertical-align: top; }
    .mono { font-family: Consolas, monospace; font-size: 12px; }
    .raw-pill { background: rgba(245,158,11,0.14); color: #fcd34d; padding: 2px 6px; border-radius: 5px; font-family: Consolas, monospace; font-size: 12px; display: inline-block; }
    .clean-pill { background: rgba(34,197,94,0.16); color: #4ade80; padding: 2px 6px; border-radius: 5px; font-family: Consolas, monospace; font-size: 12px; display: inline-block; }
    .status { padding: 2px 7px; border-radius: 5px; font-size: 11px; font-weight: 600; }
    .PAID { background: rgba(34,197,94,0.18); color: #4ade80; }
    .PENDING { background: rgba(245,158,11,0.18); color: #fbbf24; }
    .SHIPPED { background: rgba(56,189,248,0.18); color: #38bdf8; }
    .DELIVERED { background: rgba(167,139,250,0.18); color: #c4b5fd; }
    tr.flash-green { animation: fg 1.2s ease-out; }
    tr.flash-blue { animation: fb 1.2s ease-out; }
    tr.flash-red { animation: fr 1.2s ease-out; }
    @keyframes fg { 0% { background: rgba(34,197,94,0.35); } 100% { background: transparent; } }
    @keyframes fb { 0% { background: rgba(56,189,248,0.35); } 100% { background: transparent; } }
    @keyframes fr { 0% { background: rgba(239,68,68,0.38); } 100% { background: transparent; } }
  </style>
</head>
<body>
  <header>
    <h1>
      Real-Time Data Pipeline: CSV &rarr; Kafka &rarr; Raw Postgres &rarr; Python Cleaner &rarr; Clean Postgres
      <span class="badge"><span class="dot"></span> LIVE</span>
    </h1>
    <div class="actions">
      <span class="badge" id="connector-badge">Debezium: checking...</span>
      <button class="btn-err" onclick="simulateError()">&#9888; Simulate Bad JSON (DLQ)</button>
    </div>
  </header>

  <div class="kpis">
    <div class="kpi"><div class="kpi-label">Total Raw Rows</div><div class="kpi-value" id="kpi-raw" style="color:var(--accent)">-</div></div>
    <div class="kpi"><div class="kpi-label">Total Clean Rows</div><div class="kpi-value" id="kpi-clean" style="color:var(--green)">-</div></div>
    <div class="kpi"><div class="kpi-label">Rejected (Quarantined)</div><div class="kpi-value" id="kpi-rej" style="color:var(--amber)">-</div></div>
    <div class="kpi"><div class="kpi-label">Kafka DLQ Errors</div><div class="kpi-value" id="kpi-dlq" style="color:#f87171">-</div></div>
    <div class="kpi"><div class="kpi-label">Cleaning Lag</div><div class="kpi-value" id="kpi-lag">-</div></div>
    <div class="kpi"><div class="kpi-label">Latest cleaned_at</div><div class="kpi-value" id="kpi-cleaned-at" style="font-size:14px;color:var(--muted)">-</div></div>
  </div>

  <div class="tabs">
    <button class="tab active" id="tab-1" onclick="showTab(1)">1. CSV &rarr; Kafka &rarr; Raw Postgres</button>
    <button class="tab" id="tab-2" onclick="showTab(2)">2. Raw &rarr; Clean Transformation Diff</button>
    <button class="tab" id="tab-3" onclick="showTab(3)">3. Clean &amp; Rejected Postgres Live</button>
  </div>

  <!-- TAB 1: CSV -> KAFKA -> RAW POSTGRES + DLQ -->
  <div class="stage active" id="stage-1">
    <div class="grid2">
      <div class="panel">
        <div class="panel-head">
          <div class="panel-title">Apache Kafka Topic (<code>csv_orders</code>) <span class="badge blue"><span class="dot"></span> LIVE</span></div>
        </div>
        <div class="table-wrap">
          <table>
            <thead><tr><th>offset</th><th>order_id</th><th>raw customer</th><th>raw status</th><th>price</th></tr></thead>
            <tbody id="kafka-body"></tbody>
          </table>
        </div>
      </div>
      <div class="panel">
        <div class="panel-head">
          <div class="panel-title">Raw PostgreSQL (<code>public.csv_orders</code>)</div>
        </div>
        <div class="table-wrap">
          <table>
            <thead><tr><th>order_id</th><th>customer_name (raw)</th><th>product</th><th>qty</th><th>price</th><th>status</th></tr></thead>
            <tbody id="raw-body"></tbody>
          </table>
        </div>
      </div>
    </div>
    <div class="panel err">
      <div class="panel-head">
        <div class="panel-title">Dead Letter Queue (<code>csv_orders_dlq</code>) <span class="badge red">Zero-Downtime Error Capture</span></div>
      </div>
      <div class="table-wrap">
        <table>
          <thead><tr><th>time</th><th>offset</th><th>exception</th><th>bad payload</th></tr></thead>
          <tbody id="dlq-body"></tbody>
        </table>
      </div>
    </div>
  </div>

  <!-- TAB 2: BEFORE vs AFTER TRANSFORMATION DIFF -->
  <div class="stage" id="stage-2">
    <div class="panel">
      <div class="panel-head">
        <div class="panel-title">Side-by-Side Cleaning Diff (Raw Input &rarr; Python Cleaner &rarr; Clean Output)</div>
      </div>
      <div class="table-wrap">
        <table>
          <thead>
            <tr>
              <th>order_id</th>
              <th>BEFORE (Raw Postgres)</th>
              <th>AFTER (Clean Postgres)</th>
              <th>Rules Applied by Python Cleaner</th>
              <th>cleaned_at</th>
            </tr>
          </thead>
          <tbody id="diff-body"></tbody>
        </table>
      </div>
    </div>
  </div>

  <!-- TAB 3: CLEAN & REJECTED POSTGRES -->
  <div class="stage" id="stage-3">
    <div class="panel">
      <div class="panel-head">
        <div class="panel-title">Clean PostgreSQL (<code>kaf_clean.public.clean_orders</code>) <span class="badge"><span class="dot"></span> VALIDATED</span></div>
      </div>
      <div class="table-wrap">
        <table>
          <thead><tr><th>order_id</th><th>customer_name</th><th>product</th><th>qty</th><th>price</th><th>status</th><th>created_at_utc</th><th>cleaned_at</th></tr></thead>
          <tbody id="clean-body"></tbody>
        </table>
      </div>
    </div>
    <div class="panel err">
      <div class="panel-head">
        <div class="panel-title">Quarantined Rows (<code>kaf_clean.public.rejected_orders</code>)</div>
      </div>
      <div class="table-wrap">
        <table>
          <thead><tr><th>rejected_at</th><th>order_id</th><th>rejection_reason</th><th>raw_payload</th></tr></thead>
          <tbody id="rejected-body"></tbody>
        </table>
      </div>
    </div>
  </div>

  <script>
    let kafkaRows = [];
    let dlqRows = [];

    function showTab(n) {
      [1, 2, 3].forEach(i => {
        document.getElementById("tab-" + i).classList.toggle("active", i === n);
        document.getElementById("stage-" + i).classList.toggle("active", i === n);
      });
    }

    async function simulateError() {
      await fetch("/api/simulate-error", { method: "POST" });
    }

    function esc(s) {
      return String(s ?? "").replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
    }

    function renderKafka(flash = false) {
      document.getElementById("kafka-body").innerHTML = kafkaRows.slice(0, 10).map((r, i) => `
        <tr class="${flash && i === 0 ? (r.invalid ? "flash-red" : "flash-blue") : ""}">
          <td style="color:var(--accent)">${r.offset}</td>
          <td><strong>${r.order_id ?? "BAD"}</strong></td>
          <td class="mono">${esc(JSON.stringify(r.customer_name))}</td>
          <td class="mono">${esc(JSON.stringify(r.status))}</td>
          <td>${r.invalid ? "ERR" : "$" + Number(r.price).toFixed(2)}</td>
        </tr>`).join("");
    }

    function renderDlq(flash = false) {
      document.getElementById("kpi-dlq").textContent = dlqRows.length;
      document.getElementById("dlq-body").innerHTML = dlqRows.length === 0
        ? '<tr><td colspan="4" style="color:var(--muted);text-align:center">No DLQ errors yet</td></tr>'
        : dlqRows.slice(0, 8).map((e, i) => `
          <tr class="${flash && i === 0 ? "flash-red" : ""}">
            <td style="color:var(--muted)">${e.time}</td>
            <td style="color:#f87171">${e.offset}</td>
            <td class="mono" style="color:#fca5a5">${esc(e.error)}</td>
            <td class="mono" style="color:#fca5a5">${esc(e.raw)}</td>
          </tr>`).join("");
    }

    async function refreshAll() {
      const res = await fetch("/api/snapshot");
      const d = await res.json();

      document.getElementById("kpi-raw").textContent = Number(d.raw_count).toLocaleString();
      document.getElementById("kpi-clean").textContent = Number(d.clean_count).toLocaleString();
      document.getElementById("kpi-rej").textContent = Number(d.rejected_count).toLocaleString();
      document.getElementById("kpi-lag").textContent = d.lag;
      document.getElementById("kpi-cleaned-at").textContent = d.latest_cleaned_at || "-";

      document.getElementById("raw-body").innerHTML = d.raw_rows.map(r => `
        <tr>
          <td><strong>${r.order_id}</strong></td>
          <td class="mono">${esc(JSON.stringify(r.customer_name))}</td>
          <td>${esc(r.product)}</td>
          <td>${r.quantity}</td>
          <td>$${Number(r.price).toFixed(2)}</td>
          <td class="mono">${esc(JSON.stringify(r.status))}</td>
        </tr>`).join("");

      document.getElementById("diff-body").innerHTML = d.clean_rows.map(r => {
        const raw = r.raw_snapshot || {};
        return `<tr class="flash-green">
          <td><strong>${r.order_id}</strong></td>
          <td>
            <div><span class="raw-pill">${esc(JSON.stringify(raw.customer_name))}</span></div>
            <div><span class="raw-pill">${esc(JSON.stringify(raw.status))}</span> &nbsp; <span class="raw-pill">${esc(raw.created_at)}</span></div>
          </td>
          <td>
            <div><span class="clean-pill">${esc(r.customer_name)}</span></div>
            <div><span class="clean-pill">${esc(r.status)}</span> &nbsp; <span class="clean-pill">${esc(r.created_at_utc)}</span></div>
          </td>
          <td style="color:#7dd3fc;font-size:12px">${esc(r.changes_applied)}</td>
          <td style="color:var(--muted);font-size:12px">${esc(r.cleaned_at)}</td>
        </tr>`;
      }).join("");

      document.getElementById("clean-body").innerHTML = d.clean_rows.map(r => `
        <tr>
          <td><strong>${r.order_id}</strong></td>
          <td>${esc(r.customer_name)}</td>
          <td>${esc(r.product)}</td>
          <td>${r.quantity}</td>
          <td>$${Number(r.price).toFixed(2)}</td>
          <td><span class="status ${r.status}">${r.status}</span></td>
          <td class="mono" style="color:var(--muted)">${esc(r.created_at_utc)}</td>
          <td style="color:var(--muted);font-size:12px">${esc(r.cleaned_at)}</td>
        </tr>`).join("");

      document.getElementById("rejected-body").innerHTML = d.rejected_rows.length === 0
        ? '<tr><td colspan="4" style="color:var(--muted);text-align:center">No rejected rows yet</td></tr>'
        : d.rejected_rows.map(r => `
          <tr>
            <td style="color:var(--muted);font-size:12px">${esc(r.rejected_at)}</td>
            <td><strong>${r.order_id ?? "-"}</strong></td>
            <td style="color:#fbbf24;font-weight:600">${esc(r.rejection_reason)}</td>
            <td class="mono" style="color:#fca5a5">${esc(JSON.stringify(r.raw_payload))}</td>
          </tr>`).join("");
    }

    async function refreshHealth() {
      const res = await fetch("/api/health");
      const h = await res.json();
      const b = document.getElementById("connector-badge");
      b.className = h.ok ? "badge" : "badge red";
      b.textContent = h.ok ? `Debezium: ${h.connector_state} (Task 0: ${h.task_state})` : `Debezium ERROR: ${h.task_state}`;
    }

    async function loadKafkaInit() {
      const k = await (await fetch("/api/kafka-latest")).json();
      kafkaRows = k.messages;
      renderKafka(false);
      const dlq = await (await fetch("/api/dlq-latest")).json();
      dlqRows = dlq.messages;
      renderDlq(false);
    }

    new EventSource("/kafka-events").onmessage = (e) => {
      kafkaRows.unshift(JSON.parse(e.data));
      kafkaRows = kafkaRows.slice(0, 10);
      renderKafka(true);
    };
    new EventSource("/dlq-events").onmessage = (e) => {
      dlqRows.unshift(JSON.parse(e.data));
      renderDlq(true);
    };
    new EventSource("/events").onmessage = () => refreshAll();

    loadKafkaInit();
    refreshAll();
    refreshHealth();
    setInterval(refreshHealth, 5000);
  </script>
</body>
</html>
"""


def parse_kafka_record(msg) -> dict:
    try:
        raw = json.loads(msg.value.decode("utf-8"))
        p = raw.get("payload", raw)
        return {
            "invalid": False,
            "offset": msg.offset,
            "order_id": p.get("order_id"),
            "customer_name": p.get("customer_name", ""),
            "product": p.get("product", ""),
            "price": p.get("price", 0.0),
            "status": p.get("status", ""),
        }
    except Exception:
        return {
            "invalid": True,
            "offset": msg.offset,
            "order_id": None,
            "customer_name": "CORRUPTED",
            "product": "",
            "price": 0.0,
            "status": "INVALID",
        }


def parse_dlq_record(msg) -> dict:
    headers = {k: (v.decode("utf-8", errors="replace") if isinstance(v, bytes) else str(v)) for k, v in (msg.headers or [])}
    exc = headers.get("__connect.errors.exception.class.name", "ConnectError").split(".")[-1]
    emsg = headers.get("__connect.errors.exception.message", "Deserialization / Sink Error")
    ts = datetime.fromtimestamp(msg.timestamp / 1000).strftime("%H:%M:%S") if msg.timestamp else datetime.now().strftime("%H:%M:%S")
    return {
        "time": ts,
        "offset": msg.offset,
        "error": f"{exc}: {emsg}",
        "raw": (msg.value or b"").decode("utf-8", errors="replace")[:200],
    }


def fetch_kafka_latest(topic: str, parser, limit: int = 10) -> dict:
    consumer = KafkaConsumer(bootstrap_servers=KAFKA_BOOTSTRAP, consumer_timeout_ms=1000)
    try:
        if not consumer.partitions_for_topic(topic):
            return {"total_messages": 0, "messages": []}
        tp = TopicPartition(topic, 0)
        consumer.assign([tp])
        end_offset = consumer.end_offsets([tp])[tp]
        consumer.seek(tp, max(0, end_offset - limit))
        msgs = []
        for msg in consumer:
            msgs.append(parser(msg))
            if msg.offset >= end_offset - 1:
                break
        msgs.reverse()
        return {"total_messages": end_offset, "messages": msgs}
    finally:
        consumer.close()


def fetch_snapshot() -> dict:
    raw_conn = psycopg2.connect(**RAW_DB_CONFIG)
    clean_conn = psycopg2.connect(**CLEAN_DB_CONFIG)
    try:
        with raw_conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM public.csv_orders;")
            raw_count = cur.fetchone()[0]
            cur.execute("SELECT order_id, customer_name, product, quantity, price, status, created_at FROM public.csv_orders ORDER BY order_id DESC LIMIT 10;")
            raw_cols = [d[0] for d in cur.description]
            raw_rows = [dict(zip(raw_cols, r)) for r in cur.fetchall()]

        with clean_conn.cursor() as cur:
            cur.execute("SELECT COUNT(*), MAX(cleaned_at) FROM public.clean_orders;")
            clean_count, latest_cleaned = cur.fetchone()
            cur.execute("SELECT COUNT(*) FROM public.rejected_orders;")
            rejected_count = cur.fetchone()[0]

            cur.execute("SELECT order_id, customer_name, product, quantity, price, status, created_at_utc, to_char(cleaned_at AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS\"Z\"') AS cleaned_at, changes_applied, raw_snapshot FROM public.clean_orders ORDER BY order_id DESC LIMIT 10;")
            clean_cols = [d[0] for d in cur.description]
            clean_rows = [dict(zip(clean_cols, r)) for r in cur.fetchall()]

            cur.execute("SELECT order_id, raw_payload, rejection_reason, to_char(rejected_at AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS\"Z\"') AS rejected_at FROM public.rejected_orders ORDER BY id DESC LIMIT 10;")
            rej_cols = [d[0] for d in cur.description]
            rej_rows = [dict(zip(rej_cols, r)) for r in cur.fetchall()]

        return {
            "raw_count": raw_count,
            "clean_count": clean_count,
            "rejected_count": rejected_count,
            "lag": max(0, raw_count - clean_count - rejected_count),
            "latest_cleaned_at": latest_cleaned.strftime("%H:%M:%S UTC") if latest_cleaned else "-",
            "raw_rows": raw_rows,
            "clean_rows": clean_rows,
            "rejected_rows": rej_rows,
        }
    finally:
        raw_conn.close()
        clean_conn.close()


def fetch_connector_health() -> dict:
    try:
        with urllib.request.urlopen(DEBEZIUM_STATUS_URL, timeout=3) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        c = data.get("connector", {}).get("state", "UNKNOWN")
        t = data.get("tasks", [{}])[0].get("state", "NONE")
        return {"ok": c == "RUNNING" and t == "RUNNING", "connector_state": c, "task_state": t}
    except Exception:
        return {"ok": False, "connector_state": "OFFLINE", "task_state": "OFFLINE"}


class Handler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        return

    def _json(self, obj: dict) -> None:
        payload = json.dumps(obj, default=str).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def do_POST(self):
        if urlparse(self.path).path == "/api/simulate-error":
            p = KafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP)
            try:
                p.send(KAFKA_TOPIC, key=b"bad-key", value=b"{BROKEN_JSON: order_id='CORRUPT', price=INVALID}")
                p.flush()
            finally:
                p.close()
            self._json({"status": "sent"})
            return
        self.send_response(404)
        self.end_headers()

    def do_GET(self):
        path = urlparse(self.path).path
        if path == "/":
            body = HTML_PAGE.encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        if path == "/api/snapshot":
            self._json(fetch_snapshot())
            return
        if path == "/api/health":
            self._json(fetch_connector_health())
            return
        if path == "/api/kafka-latest":
            self._json(fetch_kafka_latest(KAFKA_TOPIC, parse_kafka_record))
            return
        if path == "/api/dlq-latest":
            self._json(fetch_kafka_latest(DLQ_TOPIC, parse_dlq_record))
            return
        if path in ("/kafka-events", "/dlq-events"):
            topic = KAFKA_TOPIC if path == "/kafka-events" else DLQ_TOPIC
            parser = parse_kafka_record if topic == KAFKA_TOPIC else parse_dlq_record
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.end_headers()
            consumer = KafkaConsumer(topic, bootstrap_servers=KAFKA_BOOTSTRAP, auto_offset_reset="latest")
            try:
                while True:
                    polled = consumer.poll(timeout_ms=2000)
                    if not polled:
                        self.wfile.write(b": keepalive\n\n")
                        self.wfile.flush()
                        continue
                    for recs in polled.values():
                        for msg in recs:
                            self.wfile.write(f"data: {json.dumps(parser(msg))}\n\n".encode("utf-8"))
                            self.wfile.flush()
            except (BrokenPipeError, ConnectionResetError):
                pass
            finally:
                consumer.close()
            return
        if path == "/events":
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.end_headers()
            raw_c = psycopg2.connect(**RAW_DB_CONFIG)
            clean_c = psycopg2.connect(**CLEAN_DB_CONFIG)
            raw_c.set_isolation_level(psycopg2.extensions.ISOLATION_LEVEL_AUTOCOMMIT)
            clean_c.set_isolation_level(psycopg2.extensions.ISOLATION_LEVEL_AUTOCOMMIT)
            raw_c.cursor().execute("LISTEN order_events;")
            clean_c.cursor().execute("LISTEN order_events;")
            try:
                while True:
                    ready, _, _ = select.select([raw_c, clean_c], [], [], 10.0)
                    if not ready:
                        self.wfile.write(b": keepalive\n\n")
                        self.wfile.flush()
                        continue
                    for c in ready:
                        c.poll()
                        while c.notifies:
                            n = c.notifies.pop(0)
                            self.wfile.write(f"data: {n.payload}\n\n".encode("utf-8"))
                            self.wfile.flush()
            except (BrokenPipeError, ConnectionResetError):
                pass
            finally:
                raw_c.close()
                clean_c.close()
            return
        self.send_response(404)
        self.end_headers()


def main() -> None:
    port = 5050
    server = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    print(f"3-Stage Real-Time Pipeline Dashboard running at http://localhost:{port}")
    server.serve_forever()


if __name__ == "__main__":
    main()
