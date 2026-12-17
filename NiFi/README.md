# Apache NiFi Real-Time Demo: CSV → PostgreSQL

## Architecture

```text
NiFi/data/input/*.csv
        │
        ▼
[1. GetFile] ──► [2. PutDatabaseRecord (CSVReader + DBCPConnectionPool)] ──► PostgreSQL (localhost:5433 / kafka.public.nifi_orders)
                        ├── success ──► [3a. PutFile] -> NiFi/data/processed/
                        └── failure ──► [3b. PutFile] -> NiFi/data/failed/
```

## Files
- `docker-compose.yml` — Runs Apache NiFi on `https://localhost:8443/nifi`
- `drivers/postgresql.jar` — PostgreSQL JDBC driver (mounted into `/opt/nifi/nifi-current/drivers`)
- `init_db.sql` — Creates `public.nifi_orders` in PostgreSQL (`kafka` database)
- `setup_nifi_flow.py` — Automatically builds the visual flow, enables `CSVReader` + `DBCPConnectionPool`, and starts all processors via NiFi REST API
- `generate_orders.py` — Drops sample CSV batches into `NiFi/data/input/` (one-off or live streaming)

## Setup & Run Demo

1. **Start Apache NiFi (make sure Docker Desktop is running):**
   ```powershell
   docker compose -f NiFi/docker-compose.yml up -d
   ```

2. **Create the `nifi_orders` table in PostgreSQL (`localhost:5433`, db `kafka`):**
   Run `NiFi/init_db.sql` in pgAdmin/DBeaver, or via `psql`:
   ```powershell
   psql -h localhost -p 5433 -U postgres -d kafka -f NiFi/init_db.sql
   ```

3. **Build & start the NiFi flow automatically:**
   ```powershell
   python NiFi/setup_nifi_flow.py
   ```

4. **Open NiFi UI:**
   - **URL:** https://localhost:8443/nifi (accept self-signed cert)
   - **Login:** `admin` / `nifiadmin1234`
   - Double-click **`CSV to PostgreSQL Demo`** to see the live canvas!

5. **Run the live CSV generator:**
   - Drop 1 batch of 5 rows:
     ```powershell
     python NiFi/generate_orders.py --rows 5 --batches 1
     ```
   - Drop a new 3-row CSV file every 2 seconds continuously (great for live demo!):
     ```powershell
     python NiFi/generate_orders.py --rows 3 --batches 0 --interval 2
     ```

6. **Verify in PostgreSQL (`localhost:5433`, db `kafka`):**
   ```sql
   SELECT * FROM public.nifi_orders ORDER BY order_id DESC LIMIT 20;
   ```

## Stop NiFi
```powershell
docker compose -f NiFi/docker-compose.yml down
```
