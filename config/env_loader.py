"""Shared environment loader for all Python services in this repository.

Reads the root `.env` file (without overriding existing OS environment variables)
and provides typed helpers for PostgreSQL, Kafka, Debezium, NiFi, and Airflow configs.
"""

from __future__ import annotations

import os
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent


def load_dotenv(env_path: Path | None = None) -> None:
    path = env_path or (PROJECT_ROOT / ".env")
    if not path.exists():
        return
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        os.environ.setdefault(key, value)


load_dotenv()


def require_env(key: str, default: str | None = None) -> str:
    val = os.getenv(key, default)
    if val is None or val == "":
        raise RuntimeError(f"Missing required environment variable '{key}'. Check your .env file.")
    return val


def get_raw_db_config(in_docker: bool = False) -> dict:
    host_key = "PG_DOCKER_HOST" if in_docker else "PG_HOST"
    return {
        "host": require_env(host_key),
        "port": int(require_env("PG_PORT")),
        "dbname": require_env("PG_RAW_DB"),
        "user": require_env("PG_USER"),
        "password": require_env("PG_PASSWORD"),
    }


def get_clean_db_config(in_docker: bool = False) -> dict:
    host_key = "PG_DOCKER_HOST" if in_docker else "PG_HOST"
    return {
        "host": require_env(host_key),
        "port": int(require_env("PG_PORT")),
        "dbname": require_env("PG_CLEAN_DB"),
        "user": require_env("PG_USER"),
        "password": require_env("PG_PASSWORD"),
    }
