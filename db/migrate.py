"""Apply versioned SQL migrations to the local TradeLab database."""

from __future__ import annotations

import hashlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from ingestion.db import connect

MIGRATIONS_DIR = Path(__file__).resolve().parent / "migrations"
INDEX_MIGRATIONS = {"002_raw_polymarket_nba_indexes.sql"}
# Dropped after the GCS cutover. A pending script that creates them must not run.
DROPPED_PRICE_TRADE_TABLES = (
    "raw.polymarket_nba_prices",
    "raw.polymarket_nba_trades",
)


class DroppedTableMigrationError(RuntimeError):
    """A pending migration would recreate a dropped Polymarket price or trade table."""


class LegacyPriceTradeTableError(RuntimeError):
    """A call tried to query PostgreSQL price or trade tables dropped after the GCS cutover."""


def refuse_dropped_price_trade_tables(action: str) -> None:
    """Stop a direct call before it executes SQL against the dropped tables."""

    raise LegacyPriceTradeTableError(
        f"{action} cannot query raw.polymarket_nba_prices or raw.polymarket_nba_trades. "
        "Those tables were dropped after the GCS cutover. "
        "Historical prices and trades are in GCS. Query them with query.catalog.connect()."
    )


def sql_recreates_dropped_price_or_trade_tables(sql: str) -> bool:
    """True when ``sql`` contains CREATE TABLE for a dropped price or trade table.

    CREATE INDEX scripts name those tables and do not recreate them.
    """

    lowered = sql.lower()
    if "create table" not in lowered:
        return False
    return any(name in lowered for name in DROPPED_PRICE_TRADE_TABLES)


def sql_indexes_dropped_price_or_trade_tables(sql: str) -> bool:
    """True when ``sql`` contains CREATE INDEX on a dropped price or trade table."""

    lowered = sql.lower()
    if "create index" not in lowered:
        return False
    return any(f"on {name}" in lowered for name in DROPPED_PRICE_TRADE_TABLES)


def migration_files() -> list[Path]:
    return sorted(MIGRATIONS_DIR.glob("*.sql"))


def file_checksum(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def ensure_migrations_table(conn) -> None:
    with conn.cursor() as cur:
        cur.execute("CREATE SCHEMA IF NOT EXISTS ingest")
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS ingest.schema_migrations (
                version text PRIMARY KEY,
                applied_at timestamptz NOT NULL DEFAULT now(),
                checksum text NOT NULL
            )
            """
        )
    conn.commit()


def applied_migrations(conn) -> dict[str, str]:
    with conn.cursor() as cur:
        cur.execute("SELECT version, checksum FROM ingest.schema_migrations")
        return {row[0]: row[1] for row in cur.fetchall()}


def apply_migrations(include_indexes: bool = False, only: set[str] | None = None) -> list[str]:
    conn = connect()
    applied_now: list[str] = []
    try:
        ensure_migrations_table(conn)
        already = applied_migrations(conn)
        for path in migration_files():
            version = path.name
            checksum = file_checksum(path)
            if only is not None and version not in only:
                continue
            if version in INDEX_MIGRATIONS and not include_indexes and (only is None or version not in only):
                continue
            if version in already:
                if already[version] != checksum:
                    raise RuntimeError(f"Migration {version} was already applied with a different checksum.")
                continue
            sql = path.read_text(encoding="utf-8")
            if sql_recreates_dropped_price_or_trade_tables(sql):
                raise DroppedTableMigrationError(
                    f"Migration {version} would recreate raw.polymarket_nba_prices or "
                    "raw.polymarket_nba_trades. Those tables were dropped after the GCS cutover, "
                    "so this command does not run that CREATE. "
                    "Historical prices and trades are in GCS. Query them with query.catalog.connect()."
                )
            if sql_indexes_dropped_price_or_trade_tables(sql):
                raise DroppedTableMigrationError(
                    f"Migration {version} would create indexes on raw.polymarket_nba_prices or "
                    "raw.polymarket_nba_trades. Those tables were dropped after the GCS cutover, "
                    "so this command does not run that CREATE INDEX. "
                    "Historical prices and trades are in GCS. Query them with query.catalog.connect()."
                )
            with conn.cursor() as cur:
                cur.execute(sql)
                cur.execute(
                    """
                    INSERT INTO ingest.schema_migrations (version, checksum)
                    VALUES (%s, %s)
                    """,
                    (version, checksum),
                )
            conn.commit()
            applied_now.append(version)
        return applied_now
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def main() -> None:
    include_indexes = "--include-indexes" in sys.argv
    try:
        applied = apply_migrations(include_indexes=include_indexes)
    except DroppedTableMigrationError as exc:
        print(str(exc), file=sys.stderr)
        raise SystemExit(2) from exc
    if applied:
        print("Applied migrations: " + ", ".join(applied))
    else:
        print("No pending migrations.")


if __name__ == "__main__":
    main()
