"""Export Polymarket NBA prices and trades from PostgreSQL into a versioned Parquet lake.

PostgreSQL remains the store for events, markets, and manifests. This module
streams the large price and trade tables into ZSTD Parquet, partitioned by
source season and UTC month. It does not drop or modify those PostgreSQL tables.

The original Hugging Face Parquet downloads are not used as the export source.
macOS has evicted several of them (dataless files), while PostgreSQL holds the
complete imported copy.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
import shutil
import struct
import sys
import tempfile
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
from psycopg2.extensions import connection as PgConnection
from psycopg2.extras import Json

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from db.migrate import apply_migrations, refuse_dropped_price_trade_tables
from ingestion.db import PROJECT_ROOT, connect
from ingestion.huggingface_polymarket_nba import (
    LICENSE,
    REVISION,
    SNAPSHOT_DATE,
    SOURCE_NAME,
    SOURCE_URL,
    sha256_file,
)
from query.catalog import (
    ORDER_BOOK_LIMITATION,
    complete_marker,
    connect as connect_catalog,
    create_parquet_views,
    lake_storage_root,
    revision_dir,
)

LOG = logging.getLogger("tradelab.polymarket_nba_lake")
REPORT_DIR = PROJECT_ROOT / "reports" / "polymarket-nba"
BATCH_ROWS = 100_000
MIN_FREE_BYTES = 4 * 1024**3
PROGRESS_NAME = "_progress.json"
SEASON_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
MONTH_RE = re.compile(r"^\d{4}-\d{2}$")
PARTITION_RE = re.compile(r"^polymarket_nba_(prices|trades)_(\d{4}_\d{2}|default)$")
TIMESTAMP_TYPE = pa.timestamp("ns", tz="UTC")

EXPECTED_PRICE_ROWS = 82_904_046
EXPECTED_TRADE_ROWS = 10_052_314
EXPECTED_EVENT_ROWS = 3_673
EXPECTED_MARKET_ROWS = 66_056
EXPECTED_PRICE_SEASONS = {
    "2023-24": 157_718,
    "2024-25": 13_105_814,
    "2025-26": 69_091_363,
    "2026-27": 515_049,
    "unknown": 34_102,
}
EXPECTED_TRADE_SEASONS = {
    "2023-24": 10_952,
    "2024-25": 2_742_965,
    "2025-26": 7_244_104,
    "2026-27": 49_814,
    "unknown": 4_479,
}
EXPECTED_PRICE_FIDELITY = {
    ("2023-24", "hourly"): 43_728,
    ("2023-24", "minute"): 113_990,
    ("2024-25", "hourly"): 2_392_374,
    ("2024-25", "minute"): 10_713_440,
    ("2025-26", "hourly"): 5_711_718,
    ("2025-26", "minute"): 63_379_645,
    ("2026-27", "hourly"): 158_930,
    ("2026-27", "minute"): 356_119,
    ("unknown", "hourly"): 34_102,
}

COLUMN_NOTES = (
    "source_row_number is the 0-based row index in the source season file and is kept "
    "so a Parquet row can be matched back to PostgreSQL. source_filename, source_revision, "
    "and imported_at are constant for this revision and are stored on the dataset manifest "
    "instead of repeated on every row. source_season is the hive partition column. "
    "timestamp_utc is the only timestamp column and uses nanosecond UTC precision taken from "
    "PostgreSQL timestamp_ns. The PostgreSQL timestamp column duplicates timestamp_utc at "
    "microsecond resolution and is omitted after the redundancy audit."
)

PRICE_SCHEMA = pa.schema(
    [
        pa.field("source_row_number", pa.int64(), nullable=False),
        pa.field("condition_id", pa.string()),
        pa.field("token_id", pa.string()),
        pa.field("fidelity", pa.string()),
        pa.field("timestamp_utc", TIMESTAMP_TYPE),
        pa.field("price", pa.float64()),
    ]
)
TRADE_SCHEMA = pa.schema(
    [
        pa.field("source_row_number", pa.int64(), nullable=False),
        pa.field("transaction_hash", pa.string()),
        pa.field("condition_id", pa.string()),
        pa.field("token_id", pa.string()),
        pa.field("outcome", pa.string()),
        pa.field("outcome_index", pa.int64()),
        pa.field("side", pa.string()),
        pa.field("price", pa.float64()),
        pa.field("size", pa.float64()),
        pa.field("wallet", pa.string()),
        pa.field("timestamp_utc", TIMESTAMP_TYPE),
    ]
)

NS_MISMATCH_SQL = """
    "timestamp" IS DISTINCT FROM (
        TIMESTAMPTZ '1970-01-01+00'
        + ((timestamp_ns / 1000) * INTERVAL '1 microsecond')
    )
"""


class LakeAuditError(RuntimeError):
    """Timestamp columns are not redundant, so the slim Parquet schema must not be published."""

    def __init__(self, message: str, details: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.details = details or {}


class LakeValidationError(RuntimeError):
    """Exported files do not match PostgreSQL. Files are left in place and are not registered."""


def configure_logging() -> None:
    REPORT_DIR.mkdir(parents=True, exist_ok=True)
    LOG.setLevel(logging.INFO)
    LOG.handlers.clear()
    formatter = logging.Formatter("%(asctime)s %(levelname)s %(message)s")
    stream = logging.StreamHandler(sys.stdout)
    stream.setFormatter(formatter)
    file_handler = logging.FileHandler(REPORT_DIR / "lake_export.log")
    file_handler.setFormatter(formatter)
    LOG.addHandler(stream)
    LOG.addHandler(file_handler)


def annotated_schema(schema: pa.Schema) -> pa.Schema:
    return schema.with_metadata(
        {
            b"tradelab.limitations": ORDER_BOOK_LIMITATION.encode("utf-8"),
            b"tradelab.source_revision": REVISION.encode("utf-8"),
            b"tradelab.timestamp": (
                b"timestamp_utc is timestamp[ns, UTC], decoded from PostgreSQL timestamp_ns"
            ),
        }
    )


def progress_path(revision: str = REVISION) -> Path:
    return revision_dir(revision) / PROGRESS_NAME


def stored_lake_path(path: Path) -> str:
    return path.resolve().relative_to(lake_storage_root()).as_posix()


def resolve_lake_path(stored: str) -> Path:
    """Map a manifest location to the retained local file.

    Manifest ``relative_path`` values for the migrated revision are ``gs://``
    URIs. The object path after the bucket name is still the local path under
    the lake root. Local checkpoint paths stay relative and resolve unchanged.
    """

    if stored.startswith("gs://"):
        _bucket, _separator, object_path = stored[5:].partition("/")
        if not object_path:
            raise RuntimeError(f"GCS URI has no object path: {stored}")
        return lake_storage_root() / object_path
    candidate = Path(stored)
    if candidate.is_absolute():
        return candidate
    return lake_storage_root() / stored


def require_disk_space() -> None:
    free = shutil.disk_usage(PROJECT_ROOT).free
    if free < MIN_FREE_BYTES:
        raise RuntimeError(
            f"Only {free / (1024**3):.1f} GiB is free. Refusing to write Parquet below a 4 GiB reserve."
        )


def wipe_revision(revision: str = REVISION) -> None:
    path = revision_dir(revision).resolve()
    root = (lake_storage_root() / "raw" / "polymarket" / "nba").resolve()
    if path.parent != root or not path.name.startswith("revision="):
        raise RuntimeError(f"Refusing to delete {path}")
    if path.exists():
        shutil.rmtree(path)
        LOG.info("Removed incomplete lake directory %s", path)


def ns_to_datetime(timestamp_ns: int | None) -> datetime | None:
    if timestamp_ns is None:
        return None
    seconds, remainder = divmod(int(timestamp_ns), 1_000_000_000)
    return datetime.fromtimestamp(seconds, tz=timezone.utc).replace(microsecond=remainder // 1000)


def schema_document(schema: pa.Schema) -> dict[str, Any]:
    return {
        "columns": [
            {"name": field.name, "type": str(field.type), "nullable": field.nullable}
            for field in schema
        ],
        "partition_columns": [
            {"name": "source_season", "type": "string", "location": "hive path"},
            {"name": "month", "type": "string", "location": "hive path, exposed as observation_month"},
        ],
        "view_columns_added": ["source_revision"],
    }


def load_progress() -> dict[str, Any]:
    path = progress_path()
    if not path.exists():
        return {"revision": REVISION, "prices": {}, "trades": {}}
    payload = json.loads(path.read_text(encoding="utf-8"))
    if payload.get("revision") != REVISION:
        raise RuntimeError(f"Progress file is for revision {payload.get('revision')}, not {REVISION}.")
    payload.setdefault("prices", {})
    payload.setdefault("trades", {})
    return payload


def save_progress(payload: dict[str, Any]) -> None:
    path = progress_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".json.tmp")
    temporary.write_text(json.dumps(payload, indent=2, sort_keys=True), encoding="utf-8")
    os.replace(temporary, path)


@contextmanager
def read_connection() -> Iterator[PgConnection]:
    conn = connect()
    try:
        conn.set_session(readonly=True, autocommit=False)
        with conn.cursor() as cur:
            cur.execute("SET TIME ZONE 'UTC'")
            cur.execute("SET statement_timeout = 0")
        yield conn
    except Exception:
        conn.rollback()
        raise
    else:
        conn.rollback()
    finally:
        conn.close()


def list_partitions(conn: PgConnection, kind: str) -> list[str]:
    if kind in {"prices", "trades"}:
        refuse_dropped_price_trade_tables(f"list_partitions({kind})")
    parent = f"polymarket_nba_{kind}"
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT child.relname
            FROM pg_inherits AS inheritance
            JOIN pg_class AS parent ON parent.oid = inheritance.inhparent
            JOIN pg_class AS child ON child.oid = inheritance.inhrelid
            JOIN pg_namespace AS ns ON ns.oid = parent.relnamespace
            WHERE ns.nspname = 'raw'
              AND parent.relname = %s
            ORDER BY child.relname
            """,
            (parent,),
        )
        names = [row[0] for row in cur.fetchall()]
    if not names:
        raise RuntimeError(f"No PostgreSQL partitions found for raw.{parent}.")
    for name in names:
        match = PARTITION_RE.fullmatch(name)
        if match is None or match.group(1) != kind:
            raise RuntimeError(f"Unexpected partition name {name}.")
    return names


def partition_has_rows(conn: PgConnection, name: str) -> bool:
    if name.startswith("polymarket_nba_prices") or name.startswith("polymarket_nba_trades"):
        refuse_dropped_price_trade_tables(f"partition_has_rows({name})")
    with conn.cursor() as cur:
        cur.execute(f"SELECT EXISTS (SELECT 1 FROM raw.{name} LIMIT 1)")
        return bool(cur.fetchone()[0])


class PartitionWriter:
    def __init__(self, path: Path, schema: pa.Schema) -> None:
        self.path = path
        self.tmp_path = path.with_name("part-000.parquet.tmp")
        self.rows = 0
        self.min_ns: int | None = None
        self.max_ns: int | None = None
        path.parent.mkdir(parents=True, exist_ok=True)
        if self.tmp_path.exists():
            self.tmp_path.unlink()
        self.writer: pq.ParquetWriter | None = pq.ParquetWriter(
            self.tmp_path,
            schema,
            compression="zstd",
            compression_level=3,
            use_dictionary=True,
            write_statistics=True,
        )

    def write(self, table: pa.Table, timestamps: list[int | None]) -> None:
        if self.writer is None:
            raise RuntimeError(f"Writer for {self.path} is closed.")
        table = table.replace_schema_metadata(self.writer.schema.metadata)
        self.writer.write_table(table)
        self.rows += table.num_rows
        for timestamp_ns in timestamps:
            if timestamp_ns is None:
                continue
            if self.min_ns is None or timestamp_ns < self.min_ns:
                self.min_ns = int(timestamp_ns)
            if self.max_ns is None or timestamp_ns > self.max_ns:
                self.max_ns = int(timestamp_ns)

    def finish(self) -> dict[str, Any]:
        if self.writer is not None:
            self.writer.close()
            self.writer = None
        os.replace(self.tmp_path, self.path)
        assert_parquet_footer(self.path, self.rows)
        return {
            "relative_path": stored_lake_path(self.path),
            "sha256": sha256_file(self.path),
            "byte_size": self.path.stat().st_size,
            "row_count": self.rows,
            "min_timestamp_ns": self.min_ns,
            "max_timestamp_ns": self.max_ns,
            "min_timestamp_utc": iso_datetime(ns_to_datetime(self.min_ns)),
            "max_timestamp_utc": iso_datetime(ns_to_datetime(self.max_ns)),
        }

    def abort(self) -> None:
        if self.writer is not None:
            try:
                self.writer.close()
            except Exception:
                pass
            self.writer = None
        if self.tmp_path.exists():
            self.tmp_path.unlink()
        if self.path.exists():
            self.path.unlink()


def iso_datetime(value: datetime | None) -> str | None:
    if value is None:
        return None
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def assert_parquet_footer(path: Path, expected_rows: int) -> None:
    parquet = pq.ParquetFile(path)
    if parquet.metadata.num_rows != expected_rows:
        raise LakeValidationError(
            f"{path} has {parquet.metadata.num_rows} rows in the footer, expected {expected_rows}."
        )
    for group_index in range(parquet.num_row_groups):
        group = parquet.metadata.row_group(group_index)
        for column_index in range(group.num_columns):
            compression = group.column(column_index).compression
            if compression != "ZSTD":
                raise LakeValidationError(f"{path} column {column_index} uses {compression}, not ZSTD.")


def price_table(rows: list[tuple[Any, ...]]) -> tuple[pa.Table, list[int | None]]:
    timestamps = [row[6] for row in rows]
    table = pa.Table.from_arrays(
        [
            pa.array([row[2] for row in rows], type=pa.int64()),
            pa.array([row[3] for row in rows], type=pa.string()),
            pa.array([row[4] for row in rows], type=pa.string()),
            pa.array([row[5] for row in rows], type=pa.string()),
            pa.array(timestamps, type=pa.int64()).cast(TIMESTAMP_TYPE),
            pa.array([row[7] for row in rows], type=pa.float64()),
        ],
        schema=PRICE_SCHEMA,
    )
    return table, timestamps


def trade_table(rows: list[tuple[Any, ...]]) -> tuple[pa.Table, list[int | None]]:
    timestamps = [row[12] for row in rows]
    table = pa.Table.from_arrays(
        [
            pa.array([row[2] for row in rows], type=pa.int64()),
            pa.array([row[3] for row in rows], type=pa.string()),
            pa.array([row[4] for row in rows], type=pa.string()),
            pa.array([row[5] for row in rows], type=pa.string()),
            pa.array([row[6] for row in rows], type=pa.string()),
            pa.array([row[7] for row in rows], type=pa.int64()),
            pa.array([row[8] for row in rows], type=pa.string()),
            pa.array([row[9] for row in rows], type=pa.float64()),
            pa.array([row[10] for row in rows], type=pa.float64()),
            pa.array([row[11] for row in rows], type=pa.string()),
            pa.array(timestamps, type=pa.int64()).cast(TIMESTAMP_TYPE),
        ],
        schema=TRADE_SCHEMA,
    )
    return table, timestamps


def hive_key(season: str, month: str) -> tuple[str, str]:
    if not isinstance(season, str) or SEASON_RE.fullmatch(season) is None:
        raise LakeAuditError(f"Unexpected source season {season!r}.")
    if not isinstance(month, str) or MONTH_RE.fullmatch(month) is None:
        raise LakeAuditError(f"Unexpected observation month {month!r} for season {season}.")
    return season, month


def dataset_file(kind: str, season: str, month: str) -> Path:
    return (
        revision_dir()
        / kind
        / f"source_season={season}"
        / f"month={month}"
        / "part-000.parquet"
    )


def select_sql(kind: str, partition: str) -> str:
    if kind == "prices":
        return f"""
            SELECT
                source_season,
                to_char(timestamp_utc AT TIME ZONE 'UTC', 'YYYY-MM') AS observation_month,
                source_row_number,
                condition_id,
                token_id,
                fidelity,
                timestamp_ns,
                price,
                ("timestamp" IS DISTINCT FROM timestamp_utc) AS ts_mismatch,
                ({NS_MISMATCH_SQL}) AS ns_mismatch,
                (mod(timestamp_ns, 1000) <> 0) AS sub_microsecond
            FROM raw.{partition}
        """
    return f"""
        SELECT
            source_season,
            to_char(timestamp_utc AT TIME ZONE 'UTC', 'YYYY-MM') AS observation_month,
            source_row_number,
            transaction_hash,
            condition_id,
            token_id,
            outcome,
            outcome_index,
            side,
            price,
            size,
            wallet,
            timestamp_ns,
            ("timestamp" IS DISTINCT FROM timestamp_utc) AS ts_mismatch,
            ({NS_MISMATCH_SQL}) AS ns_mismatch,
            (mod(timestamp_ns, 1000) <> 0) AS sub_microsecond
        FROM raw.{partition}
    """


def export_partition(conn: PgConnection, kind: str, partition: str) -> dict[str, Any]:
    refuse_dropped_price_trade_tables(f"export_partition({kind})")
    if not partition_has_rows(conn, partition):
        LOG.info("Skipping empty partition %s", partition)
        return {
            "rows": 0,
            "skipped_empty": True,
            "ts_mismatch": 0,
            "ns_mismatch": 0,
            "sub_microsecond": 0,
            "files": [],
        }

    schema = annotated_schema(PRICE_SCHEMA if kind == "prices" else TRADE_SCHEMA)
    build_table = price_table if kind == "prices" else trade_table
    mismatch_index = 8 if kind == "prices" else 13
    writers: dict[tuple[str, str], PartitionWriter] = {}
    kept: list[tuple[Any, ...]] = []
    keep_rows = True
    written = 0
    ts_mismatch = 0
    ns_mismatch = 0
    sub_microsecond = 0
    next_log = 1_000_000
    LOG.info("Exporting %s", partition)
    cursor = conn.cursor(name=f"lake_{kind}")
    cursor.itersize = BATCH_ROWS
    try:
        cursor.execute(select_sql(kind, partition))
        while True:
            rows = cursor.fetchmany(BATCH_ROWS)
            if not rows:
                break
            grouped: dict[tuple[str, str], list[tuple[Any, ...]]] = {}
            for row in rows:
                if row[mismatch_index] or row[mismatch_index + 1]:
                    raise LakeAuditError(
                        "Timestamp columns are not redundant and were not dropped. "
                        f"partition={partition} source_row_number={row[2]} "
                        f"timestamp_differs_from_timestamp_utc={bool(row[mismatch_index])} "
                        f"timestamp_differs_from_timestamp_ns={bool(row[mismatch_index + 1])}"
                    )
                if row[mismatch_index + 2]:
                    sub_microsecond += 1
                grouped.setdefault(hive_key(row[0], row[1]), []).append(row)
            for key, group_rows in grouped.items():
                writer = writers.get(key)
                if writer is None:
                    season, month = key
                    path = dataset_file(kind, season, month)
                    if path.exists():
                        LOG.info("Replacing uncheckpointed file %s", path)
                        path.unlink()
                    writer = PartitionWriter(path, schema)
                    writers[key] = writer
                table, timestamps = build_table(group_rows)
                writer.write(table, timestamps)
            written += len(rows)
            if keep_rows and written <= 5_000:
                kept.extend(rows)
            else:
                keep_rows = False
                kept = []
            if written >= next_log:
                LOG.info("%s: %s rows written", partition, written)
                next_log += 1_000_000
                require_disk_space()
        files = []
        for (season, month), writer in writers.items():
            stats = writer.finish()
            stats["source_season"] = season
            stats["observation_month"] = month
            files.append(stats)
        if kept:
            compare_small_partition(kind, kept, files)
        LOG.info("Finished %s with %s rows in %s file(s)", partition, written, len(files))
        return {
            "rows": written,
            "skipped_empty": False,
            "ts_mismatch": ts_mismatch,
            "ns_mismatch": ns_mismatch,
            "sub_microsecond": sub_microsecond,
            "files": files,
        }
    except Exception:
        for writer in writers.values():
            writer.abort()
        raise
    finally:
        cursor.close()


def compare_small_partition(kind: str, rows: list[tuple[Any, ...]], files: list[dict[str, Any]]) -> None:
    by_key: dict[tuple[str, str], list[tuple[Any, ...]]] = {}
    for row in rows:
        by_key.setdefault((row[0], row[1]), []).append(row)
    if len(by_key) != len(files):
        raise LakeAuditError(
            f"Small-partition compare for {kind} saw {len(by_key)} hive keys and {len(files)} files."
        )
    for stats in files:
        key = (stats["source_season"], stats["observation_month"])
        expected = by_key[key]
        path = resolve_lake_path(stats["relative_path"])
        table = pq.read_table(path)
        if table.num_rows != len(expected):
            raise LakeAuditError(f"{path} round-trip row count {table.num_rows} != {len(expected)}.")
        actual = {
            int(row_number): record
            for row_number, record in zip(
                table.column("source_row_number").to_pylist(),
                zip(
                    table.column("timestamp_utc").cast(pa.int64()).to_pylist(),
                    *(table.column(name).to_pylist() for name in value_columns(kind)),
                ),
                strict=True,
            )
        }
        for row in expected:
            timestamp_ns = row[6] if kind == "prices" else row[12]
            found = actual.get(int(row[2]))
            if found is None or found[0] != timestamp_ns or not values_match(kind, row, found[1:]):
                raise LakeAuditError(
                    f"Parquet round-trip mismatch for {kind} source_row_number={row[2]} in {path.name}."
                )
    LOG.info("Round-trip compare matched %s %s rows", len(rows), kind)


def value_columns(kind: str) -> list[str]:
    if kind == "prices":
        return ["condition_id", "token_id", "fidelity", "price"]
    return [
        "transaction_hash",
        "condition_id",
        "token_id",
        "outcome",
        "outcome_index",
        "side",
        "price",
        "size",
        "wallet",
    ]


def values_match(kind: str, source: tuple[Any, ...], actual: tuple[Any, ...]) -> bool:
    if kind == "prices":
        expected = (source[3], source[4], source[5], pack_float(source[7]))
        found = (actual[0], actual[1], actual[2], pack_float(actual[3]))
        return expected == found
    expected = (
        source[3],
        source[4],
        source[5],
        source[6],
        source[7],
        source[8],
        pack_float(source[9]),
        pack_float(source[10]),
        source[11],
    )
    found = (
        actual[0],
        actual[1],
        actual[2],
        actual[3],
        actual[4],
        actual[5],
        pack_float(actual[6]),
        pack_float(actual[7]),
        actual[8],
    )
    return expected == found


def pack_float(value: Any) -> bytes | None:
    if value is None:
        return None
    return struct.pack(">d", float(value))


def sample_row(row: tuple[Any, ...]) -> tuple[int, int | None, str | None]:
    timestamp_ns = None if row[1] is None else int(row[1])
    packed = pack_float(row[2])
    return (int(row[0]), timestamp_ns, None if packed is None else packed.hex())


def export_kind(kind: str) -> None:
    refuse_dropped_price_trade_tables(f"export_kind({kind})")
    progress = load_progress()
    with read_connection() as conn:
        partitions = list_partitions(conn, kind)
    LOG.info("%s has %s partitions", kind, len(partitions))
    for name in partitions:
        if name in progress[kind]:
            LOG.info("Skipping checkpointed partition %s", name)
            continue
        require_disk_space()
        with read_connection() as conn:
            progress[kind][name] = export_partition(conn, kind, name)
        save_progress(progress)


def file_records(kind: str) -> list[dict[str, Any]]:
    progress = load_progress()
    records = []
    for partition in progress[kind].values():
        records.extend(partition["files"])
    return records


def summed_rows(kind: str) -> int:
    progress = load_progress()
    return sum(int(partition["rows"]) for partition in progress[kind].values())


def sub_microsecond_rows(kind: str) -> int:
    progress = load_progress()
    return sum(int(partition["sub_microsecond"]) for partition in progress[kind].values())


def self_test() -> None:
    """Prove nanosecond timestamps survive Parquet and the DuckDB view before any lake write."""
    timestamp_ns = 1_702_904_403_123_456_789
    root = Path(tempfile.mkdtemp(prefix="tradelab-lake-selftest-"))
    try:
        price_path = root / "prices" / "source_season=2023-24" / "month=2023-12" / "part-000.parquet"
        trade_path = root / "trades" / "source_season=2023-24" / "month=2023-12" / "part-000.parquet"
        price_row = ("2023-24", "2023-12", 7, "cond", "token", "minute", timestamp_ns, 0.5, False, False, True)
        trade_row = (
            "2023-24",
            "2023-12",
            9,
            "0xhash",
            "cond",
            "token",
            "Yes",
            0,
            "BUY",
            0.25,
            5.5,
            "0xwallet",
            timestamp_ns,
            False,
            False,
            True,
        )
        for path, table, _timestamps in (
            (price_path, *price_table([price_row]),),
            (trade_path, *trade_table([trade_row]),),
        ):
            path.parent.mkdir(parents=True)
            schema = annotated_schema(table.schema)
            writer = pq.ParquetWriter(path, schema, compression="zstd", compression_level=3)
            writer.write_table(table.replace_schema_metadata(schema.metadata))
            writer.close()
            restored = pq.read_table(path).column("timestamp_utc").cast(pa.int64())[0].as_py()
            if restored != timestamp_ns:
                raise RuntimeError(f"Parquet timestamp precision lost: {restored} != {timestamp_ns}")
        con = duckdb.connect(database=":memory:")
        create_parquet_views(
            con,
            (root / "prices" / "**" / "*.parquet").as_posix(),
            (root / "trades" / "**" / "*.parquet").as_posix(),
            "selftest",
        )
        price = con.execute(
            """
            SELECT source_season, observation_month, epoch_ns(timestamp_utc), price, source_revision, source_row_number
            FROM prices
            """
        ).fetchone()
        trade = con.execute(
            "SELECT epoch_ns(timestamp_utc), outcome_index, side, source_revision FROM trades"
        ).fetchone()
        if price != ("2023-24", "2023-12", timestamp_ns, 0.5, "selftest", 7):
            raise RuntimeError(f"DuckDB price view mismatch: {price}")
        if trade != (timestamp_ns, 0, "BUY", "selftest"):
            raise RuntimeError(f"DuckDB trade view mismatch: {trade}")
        LOG.info("Parquet and DuckDB nanosecond self-test passed")
    finally:
        shutil.rmtree(root, ignore_errors=True)


def validate() -> dict[str, Any]:
    refuse_dropped_price_trade_tables("validate")
    progress = load_progress()
    for kind, expected in (("prices", EXPECTED_PRICE_ROWS), ("trades", EXPECTED_TRADE_ROWS)):
        if summed_rows(kind) != expected:
            raise LakeValidationError(
                f"Export wrote {summed_rows(kind)} {kind} rows; the imported dataset has {expected}."
            )
        seen = {record["relative_path"] for record in file_records(kind)}
        on_disk = {
            stored_lake_path(path)
            for path in (revision_dir() / kind).rglob("*.parquet")
            if path.is_file() and not path.name.endswith(".tmp")
        }
        if seen != on_disk:
            raise LakeValidationError(f"{kind} files on disk do not match the export checkpoint.")
        if list((revision_dir() / kind).rglob("*.parquet.tmp")):
            raise LakeValidationError(f"Incomplete temporary Parquet files remain under {kind}.")
        for record in file_records(kind):
            path = resolve_lake_path(record["relative_path"])
            if sha256_file(path) != record["sha256"]:
                raise LakeValidationError(f"Checksum changed for {record['relative_path']}.")
            assert_parquet_footer(path, int(record["row_count"]))
            fields = [(field.name, str(field.type)) for field in pq.read_schema(path)]
            expected_fields = [
                (field.name, str(field.type))
                for field in (PRICE_SCHEMA if kind == "prices" else TRADE_SCHEMA)
            ]
            if fields != expected_fields:
                raise LakeValidationError(f"Schema mismatch in {record['relative_path']}: {fields}")

    con = connect_catalog(require_complete=False, attach_postgres=True)
    try:
        with read_connection() as conn:
            relational = relational_counts(conn)
            if relational != {"events": EXPECTED_EVENT_ROWS, "markets": EXPECTED_MARKET_ROWS}:
                raise LakeValidationError(f"Events or markets changed during the export: {relational}")
            LOG.info("Scanning PostgreSQL price and trade aggregates for validation")
            postgres_prices = grouped_postgres(conn, "prices")
            postgres_trades = grouped_postgres(conn, "trades")
            samples = sample_comparisons(conn, con)
        LOG.info("Scanning Parquet aggregates with DuckDB")
        duck_prices = grouped_duckdb(con, "prices")
        duck_trades = grouped_duckdb(con, "trades")
        compare_groups(postgres_prices, duck_prices, "prices")
        compare_groups(postgres_trades, duck_trades, "trades")
        audit = timestamp_audit(postgres_prices, postgres_trades)
        if sub_microsecond_rows("prices") != audit["prices"]["sub_microsecond_rows"]:
            raise LakeValidationError("Price sub-microsecond counts from the export and the database scan disagree.")
        if sub_microsecond_rows("trades") != audit["trades"]["sub_microsecond_rows"]:
            raise LakeValidationError("Trade sub-microsecond counts from the export and the database scan disagree.")
        if audit["prices"]["timestamp_distinct_from_timestamp_utc"] or audit["prices"]["timestamp_distinct_from_ns"]:
            raise LakeAuditError("Price timestamp columns are not redundant.", audit)
        if audit["trades"]["timestamp_distinct_from_timestamp_utc"] or audit["trades"]["timestamp_distinct_from_ns"]:
            raise LakeAuditError("Trade timestamp columns are not redundant.", audit)
        season_counts = {
            "prices": season_totals(postgres_prices, with_fidelity=True),
            "trades": season_totals(postgres_trades, with_fidelity=False),
        }
        check_expected_season_totals(season_counts)
        fidelity_totals = fidelity_totals_from_groups(postgres_prices)
        if fidelity_totals != EXPECTED_PRICE_FIDELITY:
            raise LakeValidationError(f"Price fidelity totals differ from the imported dataset: {fidelity_totals}")
        multi_season = con.execute(
            """
            SELECT source_season, count(*)::BIGINT
            FROM prices
            GROUP BY 1
            ORDER BY 1
            """
        ).fetchall()
        if dict(multi_season) != EXPECTED_PRICE_SEASONS:
            raise LakeValidationError(f"DuckDB multi-season price counts differ: {multi_season}")
        report = {
            "revision": REVISION,
            "validated_at": iso_datetime(datetime.now(timezone.utc)),
            "price_rows": EXPECTED_PRICE_ROWS,
            "trade_rows": EXPECTED_TRADE_ROWS,
            "event_rows": relational["events"],
            "market_rows": relational["markets"],
            "price_files": len(file_records("prices")),
            "trade_files": len(file_records("trades")),
            "price_bytes": sum(int(record["byte_size"]) for record in file_records("prices")),
            "trade_bytes": sum(int(record["byte_size"]) for record in file_records("trades")),
            "timestamp_audit": audit,
            "export_sub_microsecond_rows": {
                "prices": sub_microsecond_rows("prices"),
                "trades": sub_microsecond_rows("trades"),
            },
            "season_counts": season_counts,
            "fidelity_counts": {f"{season}|{fidelity}": count for (season, fidelity), count in fidelity_totals.items()},
            "duckdb_price_seasons": [{"source_season": season, "rows": int(count)} for season, count in multi_season],
            "samples": samples,
            "order_book_limitation": ORDER_BOOK_LIMITATION,
            "postgres_price_and_trade_tables": "retained",
        }
        write_validation_report(report)
        LOG.info("Validation passed for %s price rows and %s trade rows", EXPECTED_PRICE_ROWS, EXPECTED_TRADE_ROWS)
        return report
    finally:
        con.close()


def relational_counts(conn: PgConnection) -> dict[str, int]:
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM raw.polymarket_nba_events")
        events = int(cur.fetchone()[0])
        cur.execute("SELECT count(*) FROM raw.polymarket_nba_markets")
        markets = int(cur.fetchone()[0])
    return {"events": events, "markets": markets}


def grouped_postgres(conn: PgConnection, kind: str) -> dict[tuple[Any, ...], dict[str, Any]]:
    refuse_dropped_price_trade_tables(f"grouped_postgres({kind})")
    if kind == "prices":
        sql = f"""
            SELECT
                source_season,
                to_char(timestamp_utc AT TIME ZONE 'UTC', 'YYYY-MM'),
                fidelity,
                count(*)::bigint,
                min(timestamp_ns),
                max(timestamp_ns),
                CAST(count(*) FILTER (WHERE price IS NULL) AS bigint),
                CAST(count(*) FILTER (WHERE condition_id IS NULL) AS bigint),
                CAST(count(*) FILTER (WHERE token_id IS NULL) AS bigint),
                CAST(count(*) FILTER (WHERE fidelity IS NULL) AS bigint),
                CAST(count(*) FILTER (WHERE timestamp_ns IS NULL) AS bigint),
                CAST(count(*) FILTER (WHERE "timestamp" IS DISTINCT FROM timestamp_utc) AS bigint),
                CAST(count(*) FILTER (WHERE {NS_MISMATCH_SQL}) AS bigint),
                CAST(count(*) FILTER (WHERE mod(timestamp_ns, 1000) <> 0) AS bigint),
                sum(source_row_number)::text
            FROM raw.polymarket_nba_prices
            GROUP BY 1, 2, 3
        """
        fidelity = True
    else:
        sql = f"""
            SELECT
                source_season,
                to_char(timestamp_utc AT TIME ZONE 'UTC', 'YYYY-MM'),
                count(*)::bigint,
                min(timestamp_ns),
                max(timestamp_ns),
                CAST(count(*) FILTER (WHERE price IS NULL) AS bigint),
                CAST(count(*) FILTER (WHERE size IS NULL) AS bigint),
                CAST(count(*) FILTER (WHERE condition_id IS NULL) AS bigint),
                CAST(count(*) FILTER (WHERE token_id IS NULL) AS bigint),
                CAST(count(*) FILTER (WHERE transaction_hash IS NULL) AS bigint),
                CAST(count(*) FILTER (WHERE wallet IS NULL) AS bigint),
                CAST(count(*) FILTER (WHERE outcome IS NULL) AS bigint),
                CAST(count(*) FILTER (WHERE side IS NULL) AS bigint),
                CAST(count(*) FILTER (WHERE timestamp_ns IS NULL) AS bigint),
                CAST(count(*) FILTER (WHERE "timestamp" IS DISTINCT FROM timestamp_utc) AS bigint),
                CAST(count(*) FILTER (WHERE {NS_MISMATCH_SQL}) AS bigint),
                CAST(count(*) FILTER (WHERE mod(timestamp_ns, 1000) <> 0) AS bigint),
                sum(source_row_number)::text
            FROM raw.polymarket_nba_trades
            GROUP BY 1, 2
        """
        fidelity = False
    with conn.cursor() as cur:
        cur.execute("SET max_parallel_workers_per_gather = 2")
        cur.execute(sql)
        rows = cur.fetchall()
    grouped = {}
    for row in rows:
        if fidelity:
            key = (row[0], row[1], row[2])
            metrics = row[3:]
            grouped[key] = price_metrics(metrics)
        else:
            key = (row[0], row[1])
            grouped[key] = trade_metrics(row[2:])
    return grouped


def price_metrics(values: tuple[Any, ...]) -> dict[str, Any]:
    return {
        "count": int(values[0]),
        "min_ns": None if values[1] is None else int(values[1]),
        "max_ns": None if values[2] is None else int(values[2]),
        "null_price": int(values[3]),
        "null_condition_id": int(values[4]),
        "null_token_id": int(values[5]),
        "null_fidelity": int(values[6]),
        "null_timestamp": int(values[7]),
        "ts_mismatch": int(values[8]),
        "ns_mismatch": int(values[9]),
        "sub_microsecond": int(values[10]),
        "sum_source_row_number": str(int(values[11])),
    }


def trade_metrics(values: tuple[Any, ...]) -> dict[str, Any]:
    return {
        "count": int(values[0]),
        "min_ns": None if values[1] is None else int(values[1]),
        "max_ns": None if values[2] is None else int(values[2]),
        "null_price": int(values[3]),
        "null_size": int(values[4]),
        "null_condition_id": int(values[5]),
        "null_token_id": int(values[6]),
        "null_transaction_hash": int(values[7]),
        "null_wallet": int(values[8]),
        "null_outcome": int(values[9]),
        "null_side": int(values[10]),
        "null_timestamp": int(values[11]),
        "ts_mismatch": int(values[12]),
        "ns_mismatch": int(values[13]),
        "sub_microsecond": int(values[14]),
        "sum_source_row_number": str(int(values[15])),
    }


def grouped_duckdb(con: duckdb.DuckDBPyConnection, kind: str) -> dict[tuple[Any, ...], dict[str, Any]]:
    if kind == "prices":
        sql = """
            SELECT
                source_season,
                observation_month,
                fidelity,
                count(*)::BIGINT,
                min(epoch_ns(timestamp_utc)),
                max(epoch_ns(timestamp_utc)),
                CAST(count(*) FILTER (WHERE price IS NULL) AS BIGINT),
                CAST(count(*) FILTER (WHERE condition_id IS NULL) AS BIGINT),
                CAST(count(*) FILTER (WHERE token_id IS NULL) AS BIGINT),
                CAST(count(*) FILTER (WHERE fidelity IS NULL) AS BIGINT),
                CAST(count(*) FILTER (WHERE timestamp_utc IS NULL) AS BIGINT),
                sum(source_row_number)::VARCHAR
            FROM prices
            GROUP BY 1, 2, 3
        """
        rows = con.execute(sql).fetchall()
        return {(row[0], row[1], row[2]): duck_price_metrics(row[3:]) for row in rows}
    sql = """
        SELECT
            source_season,
            observation_month,
            count(*)::BIGINT,
            min(epoch_ns(timestamp_utc)),
            max(epoch_ns(timestamp_utc)),
            CAST(count(*) FILTER (WHERE price IS NULL) AS BIGINT),
            CAST(count(*) FILTER (WHERE size IS NULL) AS BIGINT),
            CAST(count(*) FILTER (WHERE condition_id IS NULL) AS BIGINT),
            CAST(count(*) FILTER (WHERE token_id IS NULL) AS BIGINT),
            CAST(count(*) FILTER (WHERE transaction_hash IS NULL) AS BIGINT),
            CAST(count(*) FILTER (WHERE wallet IS NULL) AS BIGINT),
            CAST(count(*) FILTER (WHERE outcome IS NULL) AS BIGINT),
            CAST(count(*) FILTER (WHERE side IS NULL) AS BIGINT),
            CAST(count(*) FILTER (WHERE timestamp_utc IS NULL) AS BIGINT),
            sum(source_row_number)::VARCHAR
        FROM trades
        GROUP BY 1, 2
    """
    rows = con.execute(sql).fetchall()
    return {(row[0], row[1]): duck_trade_metrics(row[2:]) for row in rows}


def duck_price_metrics(values: tuple[Any, ...]) -> dict[str, Any]:
    return {
        "count": int(values[0]),
        "min_ns": None if values[1] is None else int(values[1]),
        "max_ns": None if values[2] is None else int(values[2]),
        "null_price": int(values[3]),
        "null_condition_id": int(values[4]),
        "null_token_id": int(values[5]),
        "null_fidelity": int(values[6]),
        "null_timestamp": int(values[7]),
        "sum_source_row_number": str(int(values[8])),
    }


def duck_trade_metrics(values: tuple[Any, ...]) -> dict[str, Any]:
    return {
        "count": int(values[0]),
        "min_ns": None if values[1] is None else int(values[1]),
        "max_ns": None if values[2] is None else int(values[2]),
        "null_price": int(values[3]),
        "null_size": int(values[4]),
        "null_condition_id": int(values[5]),
        "null_token_id": int(values[6]),
        "null_transaction_hash": int(values[7]),
        "null_wallet": int(values[8]),
        "null_outcome": int(values[9]),
        "null_side": int(values[10]),
        "null_timestamp": int(values[11]),
        "sum_source_row_number": str(int(values[12])),
    }


def compare_groups(
    postgres: dict[tuple[Any, ...], dict[str, Any]],
    duck: dict[tuple[Any, ...], dict[str, Any]],
    kind: str,
) -> None:
    shared = set(duck_price_metrics((0, 0, 0, 0, 0, 0, 0, 0, "0"))) if kind == "prices" else set(
        duck_trade_metrics((0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, "0"))
    )
    mismatches = []
    for key in sorted(set(postgres) | set(duck), key=lambda item: tuple("" if part is None else str(part) for part in item)):
        left = {name: postgres.get(key, {}).get(name) for name in shared}
        right = {name: duck.get(key, {}).get(name) for name in shared}
        if left != right:
            mismatches.append({"group": key, "postgres": left, "duckdb": right})
    if mismatches:
        preview = json.dumps(mismatches[:5], default=str)
        raise LakeValidationError(f"{kind} has {len(mismatches)} differing season/month groups. First: {preview}")


def timestamp_audit(
    prices: dict[tuple[Any, ...], dict[str, Any]],
    trades: dict[tuple[Any, ...], dict[str, Any]],
) -> dict[str, dict[str, int]]:
    def totals(groups: dict[tuple[Any, ...], dict[str, Any]]) -> dict[str, int]:
        return {
            "timestamp_distinct_from_timestamp_utc": sum(group["ts_mismatch"] for group in groups.values()),
            "timestamp_distinct_from_ns": sum(group["ns_mismatch"] for group in groups.values()),
            "sub_microsecond_rows": sum(group["sub_microsecond"] for group in groups.values()),
        }

    return {"prices": totals(prices), "trades": totals(trades)}


def season_totals(groups: dict[tuple[Any, ...], dict[str, Any]], with_fidelity: bool) -> dict[str, int]:
    totals: dict[str, int] = {}
    for key, metrics in groups.items():
        season = key[0]
        totals[season] = totals.get(season, 0) + metrics["count"]
    return totals


def fidelity_totals_from_groups(groups: dict[tuple[Any, ...], dict[str, Any]]) -> dict[tuple[str, str], int]:
    totals: dict[tuple[str, str], int] = {}
    for (season, _month, fidelity), metrics in groups.items():
        key = (season, fidelity)
        totals[key] = totals.get(key, 0) + metrics["count"]
    return totals


def check_expected_season_totals(season_counts: dict[str, dict[str, int]]) -> None:
    if season_counts["prices"] != EXPECTED_PRICE_SEASONS:
        raise LakeValidationError(f"PostgreSQL price season totals changed: {season_counts['prices']}")
    if season_counts["trades"] != EXPECTED_TRADE_SEASONS:
        raise LakeValidationError(f"PostgreSQL trade season totals changed: {season_counts['trades']}")


def sample_comparisons(conn: PgConnection, con: duckdb.DuckDBPyConnection) -> dict[str, Any]:
    price_samples = []
    trade_samples = []
    for season in ("2023-24", "2024-25", "2025-26", "2026-27", "unknown"):
        price_samples.append(compare_condition_sample(conn, con, "prices", season))
        trade_samples.append(compare_condition_sample(conn, con, "trades", season))
    if not all(sample["equal"] for sample in price_samples + trade_samples):
        raise LakeValidationError(f"Condition samples differ: {json.dumps(price_samples + trade_samples, default=str)}")
    return {"prices": price_samples, "trades": trade_samples}


def compare_condition_sample(
    conn: PgConnection,
    con: duckdb.DuckDBPyConnection,
    kind: str,
    season: str,
) -> dict[str, Any]:
    refuse_dropped_price_trade_tables(f"compare_condition_sample({kind})")
    table = "raw.polymarket_nba_prices" if kind == "prices" else "raw.polymarket_nba_trades"
    view = kind
    with conn.cursor() as cur:
        if kind == "prices":
            cur.execute(
                f"""
                SELECT condition_id
                FROM {table}
                WHERE source_season = %s AND fidelity = 'minute'
                LIMIT 1
                """,
                (season,),
            )
        else:
            cur.execute(
                f"SELECT condition_id FROM {table} WHERE source_season = %s LIMIT 1",
                (season,),
            )
        found = cur.fetchone()
        if found is None and kind == "prices":
            cur.execute(
                f"SELECT condition_id FROM {table} WHERE source_season = %s LIMIT 1",
                (season,),
            )
            found = cur.fetchone()
        if found is None:
            raise LakeValidationError(f"No {kind} row found for season {season}.")
        condition_id = found[0]
        if kind == "prices":
            cur.execute(
                f"""
                SELECT count(*)::bigint, min(timestamp_ns), max(timestamp_ns), sum(source_row_number)::text
                FROM {table}
                WHERE condition_id = %s AND source_season = %s
                """,
                (condition_id, season),
            )
        else:
            cur.execute(
                f"""
                SELECT count(*)::bigint, min(timestamp_ns), max(timestamp_ns), sum(source_row_number)::text
                FROM {table}
                WHERE condition_id = %s AND source_season = %s
                """,
                (condition_id, season),
            )
        postgres_stats = cur.fetchone()
        cur.execute(
            f"""
            SELECT source_row_number, timestamp_ns, price
            FROM {table}
            WHERE condition_id = %s AND source_season = %s
            ORDER BY source_row_number
            LIMIT 5
            """,
            (condition_id, season),
        )
        postgres_rows = [sample_row(row) for row in cur.fetchall()]
    stats_sql = f"""
        SELECT count(*)::BIGINT, min(epoch_ns(timestamp_utc)), max(epoch_ns(timestamp_utc)), sum(source_row_number)::VARCHAR
        FROM {view}
        WHERE condition_id = ? AND source_season = ?
    """
    duck_stats = con.execute(stats_sql, [condition_id, season]).fetchone()
    duck_rows = con.execute(
        f"""
        SELECT source_row_number, epoch_ns(timestamp_utc), price
        FROM {view}
        WHERE condition_id = ? AND source_season = ?
        ORDER BY source_row_number
        LIMIT 5
        """,
        [condition_id, season],
    ).fetchall()
    duck_rows_norm = [sample_row(row) for row in duck_rows]
    postgres_norm = (int(postgres_stats[0]), int(postgres_stats[1]), int(postgres_stats[2]), str(int(postgres_stats[3])))
    duck_norm = (int(duck_stats[0]), int(duck_stats[1]), int(duck_stats[2]), str(int(duck_stats[3])))
    equal = postgres_norm == duck_norm and postgres_rows == duck_rows_norm
    return {
        "season": season,
        "condition_id": condition_id,
        "postgres": {
            "count": postgres_norm[0],
            "min_timestamp_ns": postgres_norm[1],
            "max_timestamp_ns": postgres_norm[2],
            "sum_source_row_number": postgres_norm[3],
            "first_rows": postgres_rows,
        },
        "duckdb": {
            "count": duck_norm[0],
            "min_timestamp_ns": duck_norm[1],
            "max_timestamp_ns": duck_norm[2],
            "sum_source_row_number": duck_norm[3],
            "first_rows": duck_rows_norm,
        },
        "equal": equal,
    }


def write_validation_report(report: dict[str, Any]) -> None:
    REPORT_DIR.mkdir(parents=True, exist_ok=True)
    json_path = REPORT_DIR / "lake_validation.json"
    md_path = REPORT_DIR / "lake_validation.md"
    json_path.write_text(json.dumps(report, indent=2, default=str) + "\n", encoding="utf-8")
    audit = report["timestamp_audit"]
    lines = [
        "# Polymarket NBA Parquet lake validation",
        "",
        f"Generated at `{report['validated_at']}`.",
        "",
        f"- Revision: `{report['revision']}`",
        f"- Price rows: `{report['price_rows']}`",
        f"- Trade rows: `{report['trade_rows']}`",
        f"- Event rows still in PostgreSQL: `{report['event_rows']}`",
        f"- Market rows still in PostgreSQL: `{report['market_rows']}`",
        f"- Price files: `{report['price_files']}` ({report['price_bytes']} bytes)",
        f"- Trade files: `{report['trade_files']}` ({report['trade_bytes']} bytes)",
        "- PostgreSQL price and trade tables: retained",
        "",
        "## Timestamp audit",
        "",
        "PostgreSQL `timestamp` and `timestamp_utc` were compared on every row. "
        "`timestamp` was also compared with `timestamp_ns` truncated to microseconds. "
        "Both differences are zero, so those extra timestamp columns are not stored in Parquet. "
        "`timestamp_utc` in Parquet is `timestamp[ns, UTC]` and preserves `timestamp_ns`.",
        "",
        f"- Price rows where `timestamp` differs from `timestamp_utc`: `{audit['prices']['timestamp_distinct_from_timestamp_utc']}`",
        f"- Price rows where `timestamp` differs from `timestamp_ns` truncated to microseconds: `{audit['prices']['timestamp_distinct_from_ns']}`",
        f"- Price rows with sub-microsecond precision: `{audit['prices']['sub_microsecond_rows']}`",
        f"- Trade rows where `timestamp` differs from `timestamp_utc`: `{audit['trades']['timestamp_distinct_from_timestamp_utc']}`",
        f"- Trade rows where `timestamp` differs from `timestamp_ns` truncated to microseconds: `{audit['trades']['timestamp_distinct_from_ns']}`",
        f"- Trade rows with sub-microsecond precision: `{audit['trades']['sub_microsecond_rows']}`",
        "",
        "## Season counts",
        "",
        "DuckDB read every season in one query, and the counts match PostgreSQL.",
        "",
        "| Dataset | Season | Rows |",
        "| --- | --- | ---: |",
    ]
    for dataset in ("prices", "trades"):
        for season, count in sorted(report["season_counts"][dataset].items()):
            lines.append(f"| {dataset} | {season} | {count} |")
    lines.extend(
        [
            "",
            "## Order book limitation",
            "",
            ORDER_BOOK_LIMITATION,
            "",
            "PostgreSQL price and trade tables were not dropped.",
            "",
        ]
    )
    md_path.write_text("\n".join(lines), encoding="utf-8")
    LOG.info("Wrote %s", md_path)


def register(report: dict[str, Any]) -> None:
    apply_migrations()
    conn = connect()
    try:
        with conn.cursor() as cur:
            cur.execute("SET TIME ZONE 'UTC'")
            cur.execute(
                """
                SELECT import_completed_at, downloaded_at
                FROM raw.dataset_imports
                WHERE source_name = %s AND revision = %s
                """,
                (SOURCE_NAME, REVISION),
            )
            imported = cur.fetchone()
            if imported is None:
                raise RuntimeError("The pinned dataset import row is missing.")
            cur.execute(
                """
                SELECT f.source_filename, f.dataset_group, f.source_season, f.sha256, f.byte_size, f.source_row_count
                FROM raw.dataset_import_files AS f
                JOIN raw.dataset_imports AS i ON i.import_id = f.import_id
                WHERE i.source_name = %s AND i.revision = %s
                ORDER BY f.source_filename
                """,
                (SOURCE_NAME, REVISION),
            )
            source_files = [
                {
                    "source_filename": row[0],
                    "dataset_group": row[1],
                    "source_season": row[2],
                    "sha256": row[3],
                    "byte_size": row[4],
                    "source_row_count": row[5],
                }
                for row in cur.fetchall()
            ]
            for kind, dataset_name, schema in (
                ("prices", "polymarket_nba_prices", PRICE_SCHEMA),
                ("trades", "polymarket_nba_trades", TRADE_SCHEMA),
            ):
                files = file_records(kind)
                min_ns, max_ns = combine_bounds(files)
                metadata = {
                    "column_notes": COLUMN_NOTES,
                    "dropped_row_columns": [
                        "source_filename",
                        "source_revision",
                        "imported_at",
                        "timestamp",
                        "timestamp_ns",
                    ],
                    "canonical_timestamp": "timestamp_utc timestamp[ns, tz=UTC]",
                    "timestamp_audit": report["timestamp_audit"][kind],
                    "source_files": [row for row in source_files if row["dataset_group"] == kind],
                    "postgres_import_completed_at": iso_datetime(imported[0]),
                    "postgres_downloaded_at": iso_datetime(imported[1]),
                    "postgres_table_retained": f"raw.polymarket_nba_{kind}",
                    "order_book_included": False,
                    "compression_level": 3,
                }
                cur.execute(
                    """
                    INSERT INTO raw.lake_datasets (
                        dataset_name, source_name, source_url, source_revision, license, snapshot_date,
                        relative_path, format, compression, row_count, file_count, byte_size,
                        min_timestamp_utc, max_timestamp_utc, min_timestamp_ns, max_timestamp_ns,
                        schema_json, metadata, status, notes
                    )
                    VALUES (
                        %s, %s, %s, %s, %s, %s,
                        %s, 'parquet', 'zstd', %s, %s, %s,
                        %s, %s, %s, %s,
                        %s, %s, 'validated', %s
                    )
                    ON CONFLICT (dataset_name, source_revision) DO UPDATE SET
                        relative_path = EXCLUDED.relative_path,
                        row_count = EXCLUDED.row_count,
                        file_count = EXCLUDED.file_count,
                        byte_size = EXCLUDED.byte_size,
                        min_timestamp_utc = EXCLUDED.min_timestamp_utc,
                        max_timestamp_utc = EXCLUDED.max_timestamp_utc,
                        min_timestamp_ns = EXCLUDED.min_timestamp_ns,
                        max_timestamp_ns = EXCLUDED.max_timestamp_ns,
                        schema_json = EXCLUDED.schema_json,
                        metadata = EXCLUDED.metadata,
                        imported_at = now(),
                        status = EXCLUDED.status,
                        notes = EXCLUDED.notes
                    RETURNING dataset_id
                    """,
                    (
                        dataset_name,
                        SOURCE_NAME,
                        SOURCE_URL,
                        REVISION,
                        LICENSE,
                        SNAPSHOT_DATE,
                        stored_lake_path(revision_dir() / kind),
                        sum(int(record["row_count"]) for record in files),
                        len(files),
                        sum(int(record["byte_size"]) for record in files),
                        ns_to_datetime(min_ns),
                        ns_to_datetime(max_ns),
                        min_ns,
                        max_ns,
                        Json(schema_document(schema)),
                        Json(metadata),
                        ORDER_BOOK_LIMITATION,
                    ),
                )
                dataset_id = cur.fetchone()[0]
                cur.execute("DELETE FROM raw.lake_files WHERE dataset_id = %s", (dataset_id,))
                for record in files:
                    cur.execute(
                        """
                        INSERT INTO raw.lake_files (
                            dataset_id, relative_path, source_season, observation_month, sha256,
                            byte_size, row_count, min_timestamp_utc, max_timestamp_utc,
                            min_timestamp_ns, max_timestamp_ns
                        )
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                        """,
                        (
                            dataset_id,
                            record["relative_path"],
                            record["source_season"],
                            record["observation_month"],
                            record["sha256"],
                            record["byte_size"],
                            record["row_count"],
                            ns_to_datetime(record["min_timestamp_ns"]),
                            ns_to_datetime(record["max_timestamp_ns"]),
                            record["min_timestamp_ns"],
                            record["max_timestamp_ns"],
                        ),
                    )
            cur.execute(
                """
                UPDATE raw.dataset_imports
                SET metadata = COALESCE(metadata, '{}'::jsonb) || %s::jsonb
                WHERE source_name = %s AND revision = %s
                """,
                (
                    Json(
                        {
                            "lake_revision_path": stored_lake_path(revision_dir()),
                            "lake_status": "validated",
                            "lake_price_rows": EXPECTED_PRICE_ROWS,
                            "lake_trade_rows": EXPECTED_TRADE_ROWS,
                            "lake_registered_at": report["validated_at"],
                        }
                    ),
                    SOURCE_NAME,
                    REVISION,
                ),
            )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
    marker = {
        "revision": REVISION,
        "validated_at": report["validated_at"],
        "price_rows": EXPECTED_PRICE_ROWS,
        "trade_rows": EXPECTED_TRADE_ROWS,
        "order_book_limitation": ORDER_BOOK_LIMITATION,
        "postgres_price_and_trade_tables": "retained",
    }
    path = complete_marker()
    temporary = path.with_suffix(".json.tmp")
    temporary.write_text(json.dumps(marker, indent=2) + "\n", encoding="utf-8")
    os.replace(temporary, path)
    LOG.info("Registered lake datasets in PostgreSQL and wrote %s", path)


def combine_bounds(files: list[dict[str, Any]]) -> tuple[int | None, int | None]:
    mins = [int(record["min_timestamp_ns"]) for record in files if record["min_timestamp_ns"] is not None]
    maxs = [int(record["max_timestamp_ns"]) for record in files if record["max_timestamp_ns"] is not None]
    return (min(mins) if mins else None, max(maxs) if maxs else None)


def export_all() -> None:
    refuse_dropped_price_trade_tables("export_all")
    self_test()
    require_disk_space()
    applied = apply_migrations()
    if applied:
        LOG.info("Applied migrations: %s", ", ".join(applied))
    if complete_marker().exists():
        LOG.info("Revision %s is already validated at %s. Nothing was overwritten.", REVISION, revision_dir())
        return
    export_kind("prices")
    export_kind("trades")
    report = validate()
    register(report)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=(
            "Legacy export of Polymarket NBA prices and trades. "
            "The PostgreSQL source tables have been dropped."
        )
    )
    parser.add_argument("command", choices=["export", "validate"])
    args = parser.parse_args(argv)
    print(
        f"{args.command} is a legacy migration command. "
        "raw.polymarket_nba_prices and raw.polymarket_nba_trades no longer exist, "
        "so this command does not query them. "
        "Historical prices and trades are in GCS. Query them with query.catalog.connect().",
        file=sys.stderr,
    )
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
