"""Register or update Debezium connectors using templates + .env values."""

from __future__ import annotations

import json
import os
import re
import sys
import urllib.error
import urllib.request
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from config.env_loader import require_env  # noqa: E402

CONNECTOR_FILES = [
    PROJECT_ROOT / "Debezium" / "csv_to_postgres_demo" / "jdbc-sink-connector.json",
]


def expand_env_vars(text: str) -> str:
    def _replace(match: re.Match[str]) -> str:
        var_name = match.group(1)
        return require_env(var_name)

    return re.sub(r"\$\{([A-Z0-9_]+)\}", _replace, text)


def upsert_connector(debezium_url: str, template_path: Path) -> None:
    rendered = expand_env_vars(template_path.read_text(encoding="utf-8"))
    payload = json.loads(rendered)
    name = payload["name"]
    config = payload["config"]

    url = f"{debezium_url}/connectors/{name}/config"
    data = json.dumps(config).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=data,
        headers={"Content-Type": "application/json"},
        method="PUT",
    )
    with urllib.request.urlopen(req, timeout=10) as resp:
        res = json.loads(resp.read().decode("utf-8"))
    print(f"Registered/updated connector '{res['name']}' at {debezium_url}")


def main() -> None:
    debezium_url = require_env("DEBEZIUM_URL")
    for path in CONNECTOR_FILES:
        upsert_connector(debezium_url, path)


if __name__ == "__main__":
    main()
