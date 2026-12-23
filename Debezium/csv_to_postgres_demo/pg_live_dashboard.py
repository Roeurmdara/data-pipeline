import json
import select
import urllib.request
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

import psycopg2
import psycopg2.extensions
from kafka import KafkaConsumer, KafkaProducer, TopicPartition

DB_CONFIG = {
    "host": "localhost",
    "port": 5433,
    "dbname": "kafka",
    "user": "postgres",
    "password": "1234",
}

KAFKA_BOOTSTRAP = "localhost:9092"
KAFKA_TOPIC = "csv_orders"
DLQ_TOPIC = "csv_orders_dlq"
DEBEZIUM_STATUS_URL = "http://localhost:8083/connectors/csv-to-postgres-sink/status"
ALLOWED_TABLES = {"csv_orders", "nifi_orders"}

HTML_PAGE = """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Kafka + Debezium + PostgreSQL Live Viewer &amp; Error Monitor</title>
  <style>
    :root {
      --bg: #0f172a; --card: #1e293b; --border: #334155;
      --text: #f1f5f9; --muted: #94a3b8; --accent: #38bdf8;
      --green: #22c55e; --amber: #f59e0b; --purple: #a78bfa; --red: #ef4444;
    }
    * { box-sizing: border-box; font-family: ui-sans-serif, system-ui, -apple-system, Segoe UI, Roboto, sans-serif; }
    body { margin: 0; padding: 18px 24px; background: var(--bg); color: var(--text); }
    header { display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 12px; margin-bottom: 14px; }
    h1 { margin: 0; font-size: 19px; font-weight: 700; display: flex; align-items: center; gap: 10px; }
    .badge { display: inline-flex; align-items: center; gap: 6px; padding: 4px 10px; border-radius: 999px; font-size: 12px; font-weight: 600; background: rgba(34,197,94,0.15); color: var(--green); border: 1px solid rgba(34,197,94,0.35); }
    .badge.kafka { background: rgba(56,189,248,0.15); color: var(--accent); border-color: rgba(56,189,248,0.35); }
    .badge.err { background: rgba(239,68,68,0.16); color: #f87171; border-color: rgba(239,68,68,0.4); }
    .dot { width: 8px; height: 8px; border-radius: 50%; background: currentColor; animation: pulse 1.2s infinite; }
    @keyframes pulse { 0%, 100% { opacity: 1; } 50% { opacity: 0.3; } }
    .tabs { display: flex; gap: 8px; align-items: center; flex-wrap: wrap; }
    .tab { padding: 7px 13px; border-radius: 8px; border: 1px solid var(--border); background: var(--card); color: var(--muted); cursor: pointer; font-weight: 600; font-size: 13px; }
    .tab.active { background: var(--accent); color: #0f172a; border-color: var(--accent); }
    .btn-err { padding: 7px 13px; border-radius: 8px; border: 1px solid rgba(239,68,68,0.5); background: rgba(239,68,68,0.18); color: #fca5a5; cursor: pointer; font-weight: 700; font-size: 13px; }
    .btn-err:hover { background: rgba(239,68,68,0.32); color: #fff; }
    .grid { display: grid; grid-template-columns: 1fr 1fr; gap: 16px; margin-bottom: 16px; }
    @media (max-width: 1150px) { .grid { grid-template-columns: 1fr; } }
    .panel { background: var(--card); border: 1px solid var(--border); border-radius: 12px; padding: 14px 16px; display: flex; flex-direction: column; gap: 10px; }
    .panel.error-panel { border-color: rgba(239,68,68,0.45); }
    .panel-head { display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 8px; }
    .panel-title { font-size: 15px; font-weight: 700; display: flex; align-items: center; gap: 8px; }
    .sql-box { background: #020617; border: 1px solid var(--border); border-radius: 8px; padding: 8px 12px; font-family: Consolas, monospace; font-size: 12px; color: #7dd3fc; overflow-x: auto; }
    .kpis { display: grid; grid-template-columns: repeat(3, 1fr); gap: 10px; }
    .kpi { background: #0f172a; border: 1px solid var(--border); border-radius: 8px; padding: 9px 12px; }
    .kpi-label { font-size: 11px; color: var(--muted); text-transform: uppercase; letter-spacing: 0.05em; }
    .kpi-value { font-size: 19px; font-weight: 700; margin-top: 3px; }
    .table-wrap { border: 1px solid var(--border); border-radius: 8px; overflow: hidden; }
    table { width: 100%; border-collapse: collapse; font-size: 13px; }
    th { text-align: left; padding: 8px 10px; background: #0f172a; color: var(--muted); font-size: 11px; text-transform: uppercase; letter-spacing: 0.04em; border-bottom: 1px solid var(--border); }
    td { padding: 7px 10px; border-bottom: 1px solid rgba(51,65,85,0.6); }
    tr.new-pg { animation: flashGreen 1.2s ease-out; }
    tr.new-kafka { animation: flashBlue 1.2s ease-out; }
    tr.new-err { animation: flashRed 1.4s ease-out; }
    @keyframes flashGreen { 0% { background: rgba(34,197,94,0.35); } 100% { background: transparent; } }
    @keyframes flashBlue { 0% { background: rgba(56,189,248,0.35); } 100% { background: transparent; } }
    @keyframes flashRed { 0% { background: rgba(239,68,68,0.4); } 100% { background: transparent; } }
    .status { padding: 2px 7px; border-radius: 5px; font-size: 11px; font-weight: 600; }
    .PAID { background: rgba(34,197,94,0.18); color: #4ade80; }
    .PENDING { background: rgba(245,158,11,0.18); color: #fbbf24; }
    .SHIPPED { background: rgba(56,189,248,0.18); color: #38bdf8; }
    .DELIVERED { background: rgba(167,139,250,0.18); color: #c4b5fd; }
    .mono { font-family: Consolas, monospace; font-size: 12px; color: #fca5a5; word-break: break-all; }
    .empty { padding: 14px; color: var(--muted); text-align: center; font-size: 13px; }
  </style>
</head>
<body>
  <header>
    <h1>Real-Time Pipeline: CSV &rarr; Kafka &rarr; Debezium &rarr; PostgreSQL</h1>
    <div class="tabs">
      <button class="tab active" id="tab-csv_orders" onclick="switchTable('csv_orders')">Kafka + Debezium (csv_orders)</button>
      <button class="tab" id="tab-nifi_orders" onclick="switchTable('nifi_orders')">Apache NiFi (nifi_orders)</button>
      <button class="btn-err" onclick="simulateError()">&#9888; Simulate Bad Message (Test Error Log)</button>
    </div>
  </header>

  <div class="grid">
    <!-- LEFT: LIVE KAFKA -->
    <div class="panel">
      <div class="panel-head">
        <div class="panel-title">
          1. Apache Kafka Topic (<code>csv_orders</code>)
          <span class="badge kafka"><span class="dot"></span> LIVE CONSUMER</span>
        </div>
      </div>
      <div class="sql-box">broker: localhost:9092 &nbsp;|&nbsp; topic: csv_orders &nbsp;|&nbsp; DLQ: csv_orders_dlq</div>
      <div class="kpis">
        <div class="kpi"><div class="kpi-label">Kafka Messages</div><div class="kpi-value" id="kafka-count" style="color:var(--accent)">-</div></div>
        <div class="kpi"><div class="kpi-label">Latest Offset</div><div class="kpi-value" id="kafka-offset">-</div></div>
        <div class="kpi"><div class="kpi-label">Latest Order ID</div><div class="kpi-value" id="kafka-order">-</div></div>
      </div>
      <div class="table-wrap">
        <table>
          <thead>
            <tr>
              <th>offset</th>
              <th>order_id</th>
              <th>customer</th>
              <th>product</th>
              <th>price</th>
              <th>status</th>
            </tr>
          </thead>
          <tbody id="kafka-body"></tbody>
        </table>
      </div>
    </div>

    <!-- RIGHT: LIVE POSTGRESQL -->
    <div class="panel">
      <div class="panel-head">
        <div class="panel-title">
          2. PostgreSQL (<code id="pg-table-title">public.csv_orders</code>)
          <span class="badge"><span class="dot"></span> LIVE LISTEN/NOTIFY</span>
        </div>
      </div>
      <div class="sql-box" id="sql-preview">
        SELECT order_id, customer_name, product, quantity, price, status, created_at FROM public.csv_orders ORDER BY order_id DESC LIMIT 10;
      </div>
      <div class="kpis">
        <div class="kpi"><div class="kpi-label">DB Total Rows</div><div class="kpi-value" id="kpi-rows" style="color:var(--green)">-</div></div>
        <div class="kpi"><div class="kpi-label">Latest Order ID</div><div class="kpi-value" id="kpi-latest">-</div></div>
        <div class="kpi"><div class="kpi-label">Total Revenue</div><div class="kpi-value" id="kpi-revenue">-</div></div>
      </div>
      <div class="table-wrap">
        <table>
          <thead>
            <tr>
              <th>order_id</th>
              <th>customer</th>
              <th>product</th>
              <th>qty</th>
              <th>price</th>
              <th>status</th>
              <th>created_at</th>
            </tr>
          </thead>
          <tbody id="rows-body"></tbody>
        </table>
      </div>
    </div>
  </div>

  <!-- BOTTOM: LIVE ERROR / DLQ LOG MONITOR -->
  <div class="panel error-panel">
    <div class="panel-head">
      <div class="panel-title">
        3. Live Error &amp; Dead Letter Queue Log (<code>csv_orders_dlq</code> + Debezium Health)
        <span class="badge" id="connector-badge">Connector: checking...</span>
        <span class="badge err">Errors Caught: <span id="dlq-count">0</span></span>
      </div>
    </div>
    <div class="table-wrap">
      <table>
        <thead>
          <tr>
            <th>time</th>
            <th>dlq_offset</th>
            <th>exception / reason</th>
            <th>bad_payload (raw message)</th>
          </tr>
        </thead>
        <tbody id="dlq-body">
          <tr><td colspan="4" class="empty">No errors yet &mdash; click "Simulate Bad Message (Test Error Log)" above to test real-time error capture!</td></tr>
        </tbody>
      </table>
    </div>
  </div>

  <script>
    let currentTable = "csv_orders";
    let lastTopId = null;
    let kafkaRows = [];
    let kafkaTotal = 0;
    let dlqRows = [];

    function switchTable(tbl) {
      currentTable = tbl;
      lastTopId = null;
      document.querySelectorAll(".tab").forEach(b => b.classList.remove("active"));
      document.getElementById("tab-" + tbl).classList.add("active");
      document.getElementById("pg-table-title").textContent = "public." + tbl;
      document.getElementById("sql-preview").textContent =
        `SELECT order_id, customer_name, product, quantity, price, status, created_at FROM public.${tbl} ORDER BY order_id DESC LIMIT 10;`;
      refreshPgData();
    }

    async function simulateError() {
      await fetch("/api/simulate-error", { method: "POST" });
    }

    function renderKafka(flashFirst = false) {
      document.getElementById("kafka-count").textContent = Number(kafkaTotal).toLocaleString();
      if (kafkaRows.length > 0) {
        document.getElementById("kafka-offset").textContent = kafkaRows[0].offset;
        document.getElementById("kafka-order").textContent = kafkaRows[0].order_id ?? "BAD_MSG";
      }
      document.getElementById("kafka-body").innerHTML = kafkaRows.slice(0, 10).map((r, idx) => `
        <tr class="${flashFirst && idx === 0 ? (r.invalid ? "new-err" : "new-kafka") : ""}">
          <td style="color:var(--accent)">${r.offset}</td>
          <td><strong>${r.order_id ?? "INVALID"}</strong></td>
          <td>${r.customer_name}</td>
          <td>${r.product}</td>
          <td>${r.invalid ? "ERR" : "$" + Number(r.price).toFixed(2)}</td>
          <td><span class="status ${r.status}">${r.status}</span></td>
        </tr>
      `).join("");
    }

    function renderDlq(flashFirst = false) {
      document.getElementById("dlq-count").textContent = dlqRows.length;
      if (dlqRows.length === 0) return;
      document.getElementById("dlq-body").innerHTML = dlqRows.slice(0, 10).map((e, idx) => `
        <tr class="${flashFirst && idx === 0 ? "new-err" : ""}">
          <td style="color:var(--muted);white-space:nowrap">${e.time}</td>
          <td style="color:#f87171">${e.offset}</td>
          <td class="mono">${e.error}</td>
          <td class="mono">${e.raw}</td>
        </tr>
      `).join("");
    }

    async function loadInitialKafka() {
      const res = await fetch("/api/kafka-latest");
      const data = await res.json();
      kafkaTotal = data.total_messages;
      kafkaRows = data.messages;
      renderKafka(false);
    }

    async function loadInitialDlq() {
      const res = await fetch("/api/dlq-latest");
      const data = await res.json();
      dlqRows = data.messages;
      renderDlq(false);
    }

    async function refreshHealth() {
      const res = await fetch("/api/health");
      const h = await res.json();
      const b = document.getElementById("connector-badge");
      if (h.ok) {
        b.className = "badge";
        b.textContent = `Debezium Sink: ${h.connector_state} (Task 0: ${h.task_state})`;
      } else {
        b.className = "badge err";
        b.textContent = `Debezium Sink ERROR: ${h.error || h.task_state}`;
      }
    }

    async function refreshPgData() {
      const res = await fetch(`/api/data?table=${currentTable}`);
      const data = await res.json();
      document.getElementById("kpi-rows").textContent = Number(data.total_rows).toLocaleString();
      document.getElementById("kpi-latest").textContent = data.latest_id ?? "-";
      document.getElementById("kpi-revenue").textContent = "$" + Number(data.total_revenue || 0).toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 });

      const tbody = document.getElementById("rows-body");
      const prevTop = lastTopId;
      if (data.rows.length > 0) lastTopId = data.rows[0].order_id;

      tbody.innerHTML = data.rows.map(r => {
        const isNew = prevTop !== null && r.order_id > prevTop;
        return `<tr class="${isNew ? "new-pg" : ""}">
          <td><strong>${r.order_id}</strong></td>
          <td>${r.customer_name}</td>
          <td>${r.product}</td>
          <td>${r.quantity}</td>
          <td>$${Number(r.price).toFixed(2)}</td>
          <td><span class="status ${r.status}">${r.status}</span></td>
          <td style="color:var(--muted)">${r.created_at}</td>
        </tr>`;
      }).join("");
    }

    // 1. Live Kafka SSE stream
    const kafkaEs = new EventSource("/kafka-events");
    kafkaEs.onmessage = (e) => {
      const msg = JSON.parse(e.data);
      kafkaTotal = Math.max(kafkaTotal + 1, msg.offset + 1);
      kafkaRows.unshift(msg);
      kafkaRows = kafkaRows.slice(0, 10);
      renderKafka(true);
    };

    // 2. Live PostgreSQL LISTEN/NOTIFY SSE stream
    const pgEs = new EventSource("/events");
    pgEs.onmessage = (e) => {
      const msg = JSON.parse(e.data);
      if (msg.table === currentTable) refreshPgData();
    };

    // 3. Live Dead Letter Queue (Error Log) SSE stream
    const dlqEs = new EventSource("/dlq-events");
    dlqEs.onmessage = (e) => {
      const err = JSON.parse(e.data);
      dlqRows.unshift(err);
      renderDlq(true);
    };

    loadInitialKafka();
    loadInitialDlq();
    refreshPgData();
    refreshHealth();
    setInterval(refreshHealth, 5000);
  </script>
</body>
</html>
"""


def parse_kafka_record(msg) -> dict:
    try:
        raw = json.loads(msg.value.decode("utf-8"))
        payload = raw.get("payload", raw)
        return {
            "invalid": False,
            "partition": msg.partition,
            "offset": msg.offset,
            "order_id": payload.get("order_id"),
            "customer_name": payload.get("customer_name", ""),
            "product": payload.get("product", ""),
            "quantity": payload.get("quantity", 0),
            "price": payload.get("price", 0.0),
            "status": payload.get("status", ""),
            "created_at": payload.get("created_at", ""),
        }
    except Exception:
        return {
            "invalid": True,
            "partition": msg.partition,
            "offset": msg.offset,
            "order_id": None,
            "customer_name": "CORRUPTED MESSAGE",
            "product": (msg.value or b"").decode("utf-8", errors="replace")[:40],
            "quantity": 0,
            "price": 0.0,
            "status": "PENDING",
            "created_at": "",
        }


def parse_dlq_record(msg) -> dict:
    headers = {k: (v.decode("utf-8", errors="replace") if isinstance(v, bytes) else str(v)) for k, v in (msg.headers or [])}
    exc_class = headers.get("__connect.errors.exception.class.name", "ConnectError")
    exc_msg = headers.get("__connect.errors.exception.message", "Message failed deserialization or DB sink")
    stage = headers.get("__connect.errors.stage", "SINK")
    ts = datetime.fromtimestamp(msg.timestamp / 1000).strftime("%H:%M:%S") if msg.timestamp else datetime.now().strftime("%H:%M:%S")
    raw_val = (msg.value or b"").decode("utf-8", errors="replace")
    return {
        "time": ts,
        "offset": msg.offset,
        "error": f"[{stage}] {exc_class.split('.')[-1]}: {exc_msg}",
        "raw": raw_val[:220],
    }


def fetch_kafka_latest(topic: str, parser, limit: int = 10) -> dict:
    consumer = KafkaConsumer(bootstrap_servers=KAFKA_BOOTSTRAP, consumer_timeout_ms=1000)
    try:
        parts = consumer.partitions_for_topic(topic)
        if not parts:
            return {"total_messages": 0, "messages": []}
        tp = TopicPartition(topic, 0)
        consumer.assign([tp])
        end_offset = consumer.end_offsets([tp])[tp]
        start_offset = max(0, end_offset - limit)
        consumer.seek(tp, start_offset)
        msgs = []
        for msg in consumer:
            msgs.append(parser(msg))
            if msg.offset >= end_offset - 1:
                break
        msgs.reverse()
        return {"total_messages": end_offset, "messages": msgs}
    finally:
        consumer.close()


def fetch_connector_health() -> dict:
    try:
        with urllib.request.urlopen(DEBEZIUM_STATUS_URL, timeout=3) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        c_state = data.get("connector", {}).get("state", "UNKNOWN")
        tasks = data.get("tasks", [])
        t_state = tasks[0].get("state", "NONE") if tasks else "NO_TASK"
        trace = tasks[0].get("trace", "") if tasks else ""
        return {
            "ok": c_state == "RUNNING" and t_state == "RUNNING",
            "connector_state": c_state,
            "task_state": t_state,
            "error": trace.splitlines()[0] if trace else "",
        }
    except Exception as exc:
        return {"ok": False, "connector_state": "OFFLINE", "task_state": "OFFLINE", "error": str(exc)}


def fetch_table_data(table: str) -> dict:
    if table not in ALLOWED_TABLES:
        table = "csv_orders"
    conn = psycopg2.connect(**DB_CONFIG)
    try:
        with conn.cursor() as cur:
            cur.execute(f"SELECT COUNT(*), MAX(order_id), COALESCE(SUM(price), 0) FROM public.{table};")
            total_rows, latest_id, total_revenue = cur.fetchone()
            cur.execute(
                f"SELECT order_id, customer_name, product, quantity, price, status, created_at "
                f"FROM public.{table} ORDER BY order_id DESC LIMIT 10;"
            )
            cols = [d[0] for d in cur.description]
            rows = [dict(zip(cols, r)) for r in cur.fetchall()]
            return {
                "table": table,
                "total_rows": total_rows,
                "latest_id": latest_id,
                "total_revenue": float(total_revenue),
                "rows": rows,
            }
    finally:
        conn.close()


def send_bad_message() -> None:
    producer = KafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP)
    try:
        bad_payload = b"{BROKEN_JSON: order_id='NOT_A_NUMBER', price=INVALID}"
        producer.send(KAFKA_TOPIC, key=b"bad-key", value=bad_payload)
        producer.flush()
    finally:
        producer.close()


class Handler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        return

    def do_POST(self):
        if urlparse(self.path).path == "/api/simulate-error":
            send_bad_message()
            body = json.dumps({"status": "sent_bad_message"}).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        self.send_response(404)
        self.end_headers()

    def do_GET(self):
        parsed = urlparse(self.path)
        if parsed.path == "/":
            body = HTML_PAGE.encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return

        if parsed.path == "/api/data":
            qs = parse_qs(parsed.query)
            table = qs.get("table", ["csv_orders"])[0]
            payload = json.dumps(fetch_table_data(table)).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
            return

        if parsed.path == "/api/kafka-latest":
            payload = json.dumps(fetch_kafka_latest(KAFKA_TOPIC, parse_kafka_record)).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
            return

        if parsed.path == "/api/dlq-latest":
            payload = json.dumps(fetch_kafka_latest(DLQ_TOPIC, parse_dlq_record)).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
            return

        if parsed.path == "/api/health":
            payload = json.dumps(fetch_connector_health()).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
            return

        if parsed.path in ("/kafka-events", "/dlq-events"):
            topic = KAFKA_TOPIC if parsed.path == "/kafka-events" else DLQ_TOPIC
            parser = parse_kafka_record if topic == KAFKA_TOPIC else parse_dlq_record
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Connection", "keep-alive")
            self.end_headers()

            consumer = KafkaConsumer(topic, bootstrap_servers=KAFKA_BOOTSTRAP, auto_offset_reset="latest")
            try:
                while True:
                    polled = consumer.poll(timeout_ms=2000)
                    if not polled:
                        self.wfile.write(b": keepalive\n\n")
                        self.wfile.flush()
                        continue
                    for records in polled.values():
                        for msg in records:
                            data = json.dumps(parser(msg))
                            self.wfile.write(f"data: {data}\n\n".encode("utf-8"))
                            self.wfile.flush()
            except (BrokenPipeError, ConnectionResetError):
                pass
            finally:
                consumer.close()
            return

        if parsed.path == "/events":
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Connection", "keep-alive")
            self.end_headers()

            conn = psycopg2.connect(**DB_CONFIG)
            conn.set_isolation_level(psycopg2.extensions.ISOLATION_LEVEL_AUTOCOMMIT)
            cur = conn.cursor()
            cur.execute("LISTEN order_events;")
            try:
                while True:
                    if select.select([conn], [], [], 10.0) == ([], [], []):
                        self.wfile.write(b": keepalive\n\n")
                        self.wfile.flush()
                        continue
                    conn.poll()
                    while conn.notifies:
                        notify = conn.notifies.pop(0)
                        self.wfile.write(f"data: {notify.payload}\n\n".encode("utf-8"))
                        self.wfile.flush()
            except (BrokenPipeError, ConnectionResetError):
                pass
            finally:
                cur.close()
                conn.close()
            return

        self.send_response(404)
        self.end_headers()


def main() -> None:
    port = 5050
    server = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    print(f"Kafka + Debezium + PostgreSQL Live Viewer running at http://localhost:{port}")
    server.serve_forever()


if __name__ == "__main__":
    main()
