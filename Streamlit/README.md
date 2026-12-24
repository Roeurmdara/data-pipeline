# Streamlit Real-Time Pipeline Dashboard

## Run the Dashboard
```powershell
streamlit run Streamlit/app.py --server.port 8501
```
Open **http://localhost:8501** in your browser.

## Features
- **Auto-refresh (`@st.fragment(run_every="3s")`)** with live toggle
- **Stage 1 (`Kafka & Raw Postgres`):** Live `kafka.public.csv_orders` + `csv_orders_dlq` Dead Letter Queue + one-click **Simulate bad JSON (DLQ)** button
- **Stage 2 (`Raw -> Clean diff`):** Side-by-side before/after comparison showing exact whitespace/casing/timestamp rules applied by `stream_cleaner.py`
- **Stage 3 (`Clean & Rejected analytics`):** Interactive ECharts (Revenue by product & Orders by status), validated `kaf_clean.public.clean_orders`, quarantined `rejected_orders`, and Airflow `reconciliation_audit`
