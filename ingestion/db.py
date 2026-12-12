"""Local TradeLab PostgreSQL connection helpers.

Credentials are read from the environment and are never logged.
"""

from __future__ import annotations

import os
from pathlib import Path

import psycopg2
from psycopg2.extensions import connection as PgConnection

PROJECT_ROOT = Path(__file__).resolve().parent.parent
LOCAL_HOSTS = {"127.0.0.1", "localhost", "::1"}


def load_env(path: Path | None = None) -> dict[str, str]:
    env_path = path or (PROJECT_ROOT / ".env")
    values: dict[str, str] = {}
    if env_path.exists():
        for raw in env_path.read_text(encoding="utf-8").splitlines():
            line = raw.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            values[key.strip()] = value.strip().strip('"').strip("'")
    for key, value in os.environ.items():
        if key.startswith("POSTGRES_") or key.startswith("TRADELAB_"):
            values[key] = value
    return values


def connection_settings(allow_nonlocal: bool = False) -> dict[str, object]:
    env = load_env()
    host = env.get("POSTGRES_HOST") or env.get("TRADELAB_PG_HOST") or "127.0.0.1"
    port = int(env.get("POSTGRES_PORT") or env.get("TRADELAB_PG_PORT") or "55432")
    dbname = env.get("POSTGRES_DB") or "tradelab"
    user = env.get("POSTGRES_USER") or ""
    password = env.get("POSTGRES_PASSWORD") or ""
    if not user or not password:
        raise RuntimeError("POSTGRES_USER and POSTGRES_PASSWORD must be set in the local environment.")
    if dbname != "tradelab":
        raise RuntimeError("Refusing to connect because the configured database is not the TradeLab database.")
    if host not in LOCAL_HOSTS and not allow_nonlocal:
        raise RuntimeError("Refusing to connect to a non-local PostgreSQL host.")
    if host in LOCAL_HOSTS and port != 55432 and not allow_nonlocal:
        raise RuntimeError("Refusing to connect to a local PostgreSQL port other than the TradeLab port 55432.")
    return {
        "host": host,
        "port": port,
        "dbname": dbname,
        "user": user,
        "password": password,
    }


def connect(allow_nonlocal: bool = False) -> PgConnection:
    settings = connection_settings(allow_nonlocal=allow_nonlocal)
    conn = psycopg2.connect(
        host=settings["host"],
        port=settings["port"],
        dbname=settings["dbname"],
        user=settings["user"],
        password=settings["password"],
        connect_timeout=10,
        application_name="tradelab-hf-polymarket-nba",
    )
    conn.autocommit = False
    with conn.cursor() as cur:
        cur.execute("SELECT current_database(), inet_server_addr()")
        database, _addr = cur.fetchone()
        if database != "tradelab":
            conn.close()
            raise RuntimeError("Connected database is not tradelab.")
    conn.commit()
    return conn
