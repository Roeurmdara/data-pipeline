import json
import ssl
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from config.env_loader import get_raw_db_config, require_env  # noqa: E402

NIFI_API = require_env("NIFI_API_URL", "https://localhost:8443/nifi-api")
USERNAME = require_env("NIFI_USER")
PASSWORD = require_env("NIFI_PASSWORD")
RAW_DB_DOCKER = get_raw_db_config(in_docker=True)

PG_NAME = "CSV to PostgreSQL Demo"

AVRO_SCHEMA = json.dumps(
    {
        "type": "record",
        "name": "NifiOrder",
        "fields": [
            {"name": "order_id", "type": "int"},
            {"name": "customer_name", "type": ["null", "string"]},
            {"name": "product", "type": ["null", "string"]},
            {"name": "quantity", "type": ["null", "int"]},
            {"name": "price", "type": ["null", "double"]},
            {"name": "status", "type": ["null", "string"]},
            {"name": "created_at", "type": ["null", "string"]},
        ],
    }
)

SSL_CTX = ssl._create_unverified_context()


def api_request(method: str, path: str, token: str | None = None, body: dict | str | None = None, content_type: str = "application/json"):
    url = f"{NIFI_API}{path}"
    data = None
    if body is not None:
        if isinstance(body, dict):
            data = json.dumps(body).encode("utf-8")
        else:
            data = body.encode("utf-8")
    headers = {"Content-Type": content_type}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, context=SSL_CTX, timeout=15) as resp:
        raw = resp.read().decode("utf-8")
        if not raw:
            return None
        try:
            return json.loads(raw)
        except json.JSONDecodeError:
            return raw


def wait_for_nifi(timeout_seconds: int = 120) -> str:
    print("Waiting for Apache NiFi API at https://localhost:8443/nifi-api ...")
    deadline = time.time() + timeout_seconds
    form = urllib.parse.urlencode({"username": USERNAME, "password": PASSWORD})
    while time.time() < deadline:
        try:
            token = api_request(
                "POST",
                "/access/token",
                body=form,
                content_type="application/x-www-form-urlencoded",
            )
            if token:
                print("Authenticated with NiFi successfully.")
                return token
        except Exception:
            time.sleep(3)
    raise RuntimeError("Timed out waiting for NiFi API to become ready.")


def get_root_pg_id(token: str) -> str:
    flow = api_request("GET", "/flow/process-groups/root", token=token)
    return flow["processGroupFlow"]["id"]


def find_existing_pg(token: str, root_id: str, name: str) -> str | None:
    flow = api_request("GET", f"/flow/process-groups/{root_id}", token=token)
    for pg in flow["processGroupFlow"]["flow"]["processGroups"]:
        if pg["component"]["name"] == name:
            return pg["id"]
    return None


def create_process_group(token: str, root_id: str, name: str) -> str:
    pg = api_request(
        "POST",
        f"/process-groups/{root_id}/process-groups",
        token=token,
        body={
            "revision": {"version": 0},
            "component": {
                "name": name,
                "position": {"x": 300.0, "y": 150.0},
            },
        },
    )
    return pg["id"]


def create_controller_service(token: str, pg_id: str, cs_type: str, name: str, properties: dict) -> str:
    cs = api_request(
        "POST",
        f"/process-groups/{pg_id}/controller-services",
        token=token,
        body={
            "revision": {"version": 0},
            "component": {
                "type": cs_type,
                "name": name,
                "properties": properties,
            },
        },
    )
    return cs["id"]


def enable_controller_service(token: str, cs_id: str) -> None:
    cs = api_request("GET", f"/controller-services/{cs_id}", token=token)
    version = cs["revision"]["version"]
    api_request(
        "PUT",
        f"/controller-services/{cs_id}/run-status",
        token=token,
        body={
            "revision": {"version": version},
            "state": "ENABLED",
        },
    )
    for _ in range(30):
        status = api_request("GET", f"/controller-services/{cs_id}", token=token)
        if status["component"]["state"] == "ENABLED":
            return
        time.sleep(1)
    raise RuntimeError(f"Controller service {cs_id} did not reach ENABLED state.")


def create_processor(token: str, pg_id: str, proc_type: str, name: str, x: float, y: float, properties: dict, auto_terminated: list[str] | None = None, scheduling_period: str = "1 sec") -> str:
    proc = api_request(
        "POST",
        f"/process-groups/{pg_id}/processors",
        token=token,
        body={
            "revision": {"version": 0},
            "component": {
                "type": proc_type,
                "name": name,
                "position": {"x": x, "y": y},
                "config": {
                    "properties": properties,
                    "schedulingPeriod": scheduling_period,
                    "autoTerminatedRelationships": auto_terminated or [],
                },
            },
        },
    )
    return proc["id"]


def connect(token: str, pg_id: str, src_id: str, dst_id: str, relationships: list[str], dst_type: str = "PROCESSOR", bends: list[dict] | None = None) -> None:
    comp = {
        "source": {"id": src_id, "groupId": pg_id, "type": "PROCESSOR"},
        "destination": {"id": dst_id, "groupId": pg_id, "type": dst_type},
        "selectedRelationships": relationships,
    }
    if bends:
        comp["bends"] = bends
    api_request(
        "POST",
        f"/process-groups/{pg_id}/connections",
        token=token,
        body={"revision": {"version": 0}, "component": comp},
    )


def create_funnel(token: str, pg_id: str, x: float, y: float) -> str:
    funnel = api_request(
        "POST",
        f"/process-groups/{pg_id}/funnels",
        token=token,
        body={"revision": {"version": 0}, "component": {"position": {"x": x, "y": y}}},
    )
    return funnel["id"]


def start_process_group(token: str, pg_id: str) -> None:
    api_request(
        "PUT",
        f"/flow/process-groups/{pg_id}",
        token=token,
        body={"id": pg_id, "state": "RUNNING"},
    )


def main() -> None:
    token = wait_for_nifi()
    root_id = get_root_pg_id(token)

    existing = find_existing_pg(token, root_id, PG_NAME)
    if existing:
        # Remove incomplete or old PG so we can recreate cleanly
        flow = api_request("GET", f"/flow/process-groups/{existing}", token=token)
        if not flow["processGroupFlow"]["flow"]["processors"]:
            print(f"Removing incomplete Process Group '{PG_NAME}' (id={existing})...")
            for cs in flow["processGroupFlow"]["flow"].get("controllerServices", []):
                pass
            cs_list = api_request("GET", f"/flow/process-groups/{existing}/controller-services", token=token)["controllerServices"]
            for cs in cs_list:
                cs_id = cs["id"]
                if cs["component"]["state"] != "DISABLED":
                    api_request("PUT", f"/controller-services/{cs_id}/run-status", token=token, body={"revision": {"version": cs["revision"]["version"]}, "state": "DISABLED"})
                    time.sleep(1)
            pg_obj = api_request("GET", f"/process-groups/{existing}", token=token)
            api_request("DELETE", f"/process-groups/{existing}?version={pg_obj['revision']['version']}", token=token)
        else:
            print(f"Process Group '{PG_NAME}' already exists (id={existing}). Starting it...")
            start_process_group(token, existing)
            print("Done.")
            return

    pg_id = create_process_group(token, root_id, PG_NAME)
    print(f"Created Process Group '{PG_NAME}' (id={pg_id})")

    # 1. Controller Services: CSVReader + DBCPConnectionPool
    csv_reader_id = create_controller_service(
        token,
        pg_id,
        "org.apache.nifi.csv.CSVReader",
        "Orders CSVReader",
        {
            "Schema Access Strategy": "schema-text-property",
            "Schema Text": AVRO_SCHEMA,
            "Treat First Line as Header": "true",
            "CSV Format": "custom",
            "Value Separator": ",",
            "Trim Fields": "true",
        },
    )
    dbcp_id = create_controller_service(
        token,
        pg_id,
        "org.apache.nifi.dbcp.DBCPConnectionPool",
        "Postgres Kafka DBCP",
        {
            "Database Connection URL": f"jdbc:postgresql://{RAW_DB_DOCKER['host']}:{RAW_DB_DOCKER['port']}/{RAW_DB_DOCKER['dbname']}",
            "Database Driver Class Name": "org.postgresql.Driver",
            "Database Driver Locations": "/opt/nifi/nifi-current/drivers/postgresql.jar",
            "Database User": RAW_DB_DOCKER["user"],
            "Password": RAW_DB_DOCKER["password"],
        },
    )

    print("Enabling controller services...")
    enable_controller_service(token, csv_reader_id)
    enable_controller_service(token, dbcp_id)
    print("Controller services enabled.")

    # 2. Processors + Funnel laid out cleanly (GetFile -> PutDatabaseRecord -> Funnel)
    get_file_id = create_processor(
        token,
        pg_id,
        "org.apache.nifi.processors.standard.GetFile",
        "1. Read CSV Orders",
        x=100.0,
        y=60.0,
        properties={
            "Input Directory": "/opt/nifi/nifi-current/data/input",
            "File Filter": r".*\.csv$",
            "Keep Source File": "false",
        },
        scheduling_period="1 sec",
    )

    put_db_id = create_processor(
        token,
        pg_id,
        "org.apache.nifi.processors.standard.PutDatabaseRecord",
        "2. Upsert into PostgreSQL",
        x=100.0,
        y=420.0,
        properties={
            "Record Reader": csv_reader_id,
            "Statement Type": "UPSERT",
            "Database Connection Pooling Service": dbcp_id,
            "Database Type": "PostgreSQL",
            "Schema Name": "public",
            "Table Name": "nifi_orders",
            "Update Keys": "order_id",
            "Translate Field Names": "true",
            "Unmatched Field Behavior": "Ignore Unmatched Fields",
        },
        auto_terminated=[],
        scheduling_period="0 sec",
    )

    funnel_id = create_funnel(token, pg_id, x=920.0, y=460.0)

    # 3. Connections (with separate failure / success / retry queues into Funnel)
    connect(token, pg_id, get_file_id, put_db_id, ["success"])
    connect(token, pg_id, put_db_id, funnel_id, ["failure"], dst_type="FUNNEL", bends=[{"x": 640.0, "y": 370.0}])
    connect(token, pg_id, put_db_id, funnel_id, ["success"], dst_type="FUNNEL", bends=[{"x": 640.0, "y": 480.0}])
    connect(token, pg_id, put_db_id, funnel_id, ["retry"], dst_type="FUNNEL", bends=[{"x": 640.0, "y": 590.0}])

    # 4. Start the entire Process Group
    start_process_group(token, pg_id)
    print(f"NiFi flow '{PG_NAME}' is built and RUNNING!")
    print("Open https://localhost:8443/nifi (login with NIFI_USER / NIFI_PASSWORD from .env) and double-click 'CSV to PostgreSQL Demo'.")


if __name__ == "__main__":
    main()
