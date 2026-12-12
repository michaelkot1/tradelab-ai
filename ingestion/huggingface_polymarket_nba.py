#!/usr/bin/env python3
"""Import the pinned Hugging Face Polymarket NBA dataset into TradeLab PostgreSQL.

The importer downloads the published Parquet files, loads them with PostgreSQL COPY,
and records file-level progress so an interrupted run can resume without duplicating rows.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import logging
import struct
import sys
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable

import pyarrow as pa
import pyarrow.parquet as pq
import requests

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from db.migrate import (
    DroppedTableMigrationError,
    apply_migrations,
    refuse_dropped_price_trade_tables,
)
from ingestion.db import PROJECT_ROOT, connect

SOURCE_NAME = "huggingface/epinnock/polymarket-nba"
SOURCE_URL = "https://huggingface.co/datasets/epinnock/polymarket-nba"
REVISION = "a093af1820a6050f6d9c02f0282b56ca52b9acad"
LICENSE = "cc-by-4.0"
SNAPSHOT_DATE = date(2026, 10, 8)
DATA_DIR = PROJECT_ROOT / "data" / "external" / "huggingface" / "polymarket-nba"
CACHE_DIR = Path("/tmp/tradelab-hf-polymarket-nba")
REPORT_DIR = PROJECT_ROOT / "reports" / "polymarket-nba"
LOCK_KEY = 87421001
PRICE_BATCH = 80_000
TRADE_BATCH = 50_000
SMALL_BATCH = 5_000

EXPECTED_FILES = [
    "data/events.parquet",
    "data/markets.parquet",
    "data/prices/prices-2023-24.parquet",
    "data/prices/prices-2024-25.parquet",
    "data/prices/prices-2025-26.parquet",
    "data/prices/prices-2026-27.parquet",
    "data/prices/prices-unknown.parquet",
    "data/trades/trades-2023-24.parquet",
    "data/trades/trades-2024-25.parquet",
    "data/trades/trades-2025-26.parquet",
    "data/trades/trades-2026-27.parquet",
    "data/trades/trades-unknown.parquet",
]

LOG = logging.getLogger("tradelab.hf_polymarket_nba")


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def iso(dt: datetime | None) -> str | None:
    if dt is None:
        return None
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def configure_logging() -> None:
    REPORT_DIR.mkdir(parents=True, exist_ok=True)
    LOG.setLevel(logging.INFO)
    LOG.handlers.clear()
    formatter = logging.Formatter("%(asctime)s %(levelname)s %(message)s")
    stream = logging.StreamHandler(sys.stdout)
    stream.setFormatter(formatter)
    file_handler = logging.FileHandler(REPORT_DIR / "import.log", encoding="utf-8")
    file_handler.setFormatter(formatter)
    LOG.addHandler(stream)
    LOG.addHandler(file_handler)


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def season_from_filename(source_filename: str) -> str | None:
    stem = Path(source_filename).stem
    if stem.startswith("prices-"):
        return stem.removeprefix("prices-")
    if stem.startswith("trades-"):
        return stem.removeprefix("trades-")
    return None


def dataset_group(source_filename: str) -> str:
    if source_filename.endswith("events.parquet"):
        return "events"
    if source_filename.endswith("markets.parquet"):
        return "markets"
    if "/prices/" in source_filename or source_filename.startswith("data/prices/"):
        return "prices"
    if "/trades/" in source_filename or source_filename.startswith("data/trades/"):
        return "trades"
    return "other"


def file_is_readable(path: Path) -> bool:
    try:
        with path.open("rb") as handle:
            handle.read(1)
        return True
    except OSError:
        return False


def local_path(source_filename: str) -> Path:
    """Return a readable local copy of a dataset file.

    The project copy under Documents may be an iCloud placeholder. When that
    happens, use or refresh a cache outside the synced Documents folder.
    """
    path = DATA_DIR / source_filename
    cache_path = CACHE_DIR / source_filename
    if cache_path.exists() and file_is_readable(cache_path):
        return cache_path
    if path.exists() and file_is_readable(path):
        return path
    if path.exists():
        cache_path.parent.mkdir(parents=True, exist_ok=True)
        try:
            cache_path.write_bytes(path.read_bytes())
            if file_is_readable(cache_path):
                return cache_path
        except OSError:
            pass
    return path


def parse_source_timestamp(value: Any) -> datetime | None:
    if value in (None, ""):
        return None
    text = str(value).strip()
    if not text:
        return None
    text = text.replace("Z", "+00:00")
    if " " in text and "T" not in text:
        text = text.replace(" ", "T", 1)
    if text.endswith("+00"):
        text += ":00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def ns_to_utc(timestamp_ns: int | None) -> datetime | None:
    if timestamp_ns is None:
        return None
    return datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(microseconds=timestamp_ns // 1000)


def fmt_ts(value: datetime | None) -> str | None:
    if value is None:
        return None
    return value.astimezone(timezone.utc).isoformat()


def fmt_bool(value: Any) -> str | None:
    if value is None:
        return None
    return "true" if bool(value) else "false"


def fmt_float(value: Any) -> str | None:
    if value is None:
        return None
    return format(float(value), ".17g")


def fmt_int(value: Any) -> str | None:
    if value is None:
        return None
    return str(int(value))


def pg_text_array(values: Any) -> str | None:
    if values is None:
        return None
    items: list[str] = []
    for value in list(values):
        if value is None:
            items.append("NULL")
        else:
            text = str(value).replace("\\", "\\\\").replace('"', '\\"')
            items.append(f'"{text}"')
    return "{" + ",".join(items) + "}"


def pg_float_array(values: Any) -> str | None:
    if values is None:
        return None
    items: list[str] = []
    for value in list(values):
        if value is None:
            items.append("NULL")
        else:
            items.append(format(float(value), ".17g"))
    return "{" + ",".join(items) + "}"


def csv_cell(value: Any) -> str:
    if value is None:
        return ""
    text = str(value)
    if text == "" or any(ch in text for ch in (",", '"', "\n", "\r")):
        return '"' + text.replace('"', '""') + '"'
    return text


def rows_to_csv(rows: Iterable[list[Any]]) -> io.StringIO:
    buffer = io.StringIO()
    for row in rows:
        buffer.write(",".join(csv_cell(value) for value in row))
        buffer.write("\n")
    buffer.seek(0)
    return buffer


def copy_rows(cur, table: str, columns: list[str], rows: list[list[Any]]) -> None:
    if not rows:
        return
    payload = rows_to_csv(rows)
    column_sql = ", ".join(columns)
    cur.copy_expert(
        f"COPY {table} ({column_sql}) FROM STDIN WITH (FORMAT csv, NULL '')",
        payload,
    )


def list_remote_files() -> list[dict[str, Any]]:
    url = f"https://huggingface.co/api/datasets/epinnock/polymarket-nba/tree/{REVISION}?recursive=true"
    response = requests.get(url, timeout=60)
    response.raise_for_status()
    files = []
    for item in response.json():
        if item.get("type") != "file":
            continue
        path = item["path"]
        if path == "README.md" or path.endswith(".parquet"):
            files.append(item)
    return files


def download_dataset(force: bool = False) -> dict[str, Any]:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    remote_files = list_remote_files()
    remote_paths = {item["path"] for item in remote_files}
    missing_expected = [path for path in EXPECTED_FILES if path not in remote_paths]
    if missing_expected:
        LOG.warning("Pinned revision is missing expected files: %s", ", ".join(missing_expected))
    extra_parquet = sorted(
        path for path in remote_paths if path.endswith(".parquet") and path not in EXPECTED_FILES
    )
    if extra_parquet:
        LOG.info("Pinned revision contains additional Parquet files: %s", ", ".join(extra_parquet))

    downloaded: list[dict[str, Any]] = []
    for item in remote_files:
        rel = item["path"]
        dest = DATA_DIR / rel
        dest.parent.mkdir(parents=True, exist_ok=True)
        expected_size = int(item.get("lfs", {}).get("size") or item.get("size") or 0)
        expected_sha = item.get("lfs", {}).get("oid")
        needs_download = force or not dest.exists() or (expected_size and dest.stat().st_size != expected_size)
        if not needs_download and expected_sha:
            needs_download = sha256_file(dest) != expected_sha
        if needs_download:
            url = f"{SOURCE_URL}/resolve/{REVISION}/{rel}"
            LOG.info("Downloading %s", rel)
            with requests.get(url, stream=True, timeout=120) as response:
                response.raise_for_status()
                tmp = dest.with_suffix(dest.suffix + ".partial")
                with tmp.open("wb") as handle:
                    for chunk in response.iter_content(chunk_size=1024 * 1024):
                        if chunk:
                            handle.write(chunk)
                tmp.replace(dest)
        else:
            LOG.info("Using existing file %s", rel)
        digest = sha256_file(dest)
        if expected_sha and digest != expected_sha:
            raise RuntimeError(f"Checksum mismatch for {rel}")
        if expected_size and dest.stat().st_size != expected_size:
            raise RuntimeError(f"Size mismatch for {rel}")
        downloaded.append(
            {
                "path": rel,
                "bytes": dest.stat().st_size,
                "sha256": digest,
                "expected_sha256": expected_sha,
            }
        )

    metadata = {
        "source_name": SOURCE_NAME,
        "source_url": SOURCE_URL,
        "revision": REVISION,
        "license": LICENSE,
        "snapshot_date": SNAPSHOT_DATE.isoformat(),
        "downloaded_at": iso(utc_now()),
        "files": downloaded,
    }
    REPORT_DIR.mkdir(parents=True, exist_ok=True)
    (REPORT_DIR / "source_metadata.json").write_text(json.dumps(metadata, indent=2) + "\n", encoding="utf-8")
    (DATA_DIR / "source_metadata.json").write_text(json.dumps(metadata, indent=2) + "\n", encoding="utf-8")
    return metadata


def parquet_files() -> list[str]:
    found = []
    data_root = DATA_DIR / "data"
    if not data_root.exists():
        return list(EXPECTED_FILES)
    for path in sorted(data_root.rglob("*.parquet")):
        found.append(str(path.relative_to(DATA_DIR)))
    return found or list(EXPECTED_FILES)


def inspect_file(source_filename: str) -> dict[str, Any]:
    path = local_path(source_filename)
    parquet = pq.ParquetFile(path)
    return {
        "source_filename": source_filename,
        "dataset_group": dataset_group(source_filename),
        "source_season": season_from_filename(source_filename),
        "rows": parquet.metadata.num_rows,
        "row_groups": parquet.metadata.num_row_groups,
        "columns": parquet.schema_arrow.names,
        "bytes": path.stat().st_size,
        "sha256": sha256_file(path),
    }


def ensure_local_files() -> None:
    missing = [name for name in EXPECTED_FILES if not local_path(name).exists()]
    if missing:
        LOG.info("Missing local files; downloading pinned revision.")
        download_dataset()
        missing = [name for name in EXPECTED_FILES if not local_path(name).exists()]
        if missing:
            raise RuntimeError("Dataset download did not produce: " + ", ".join(missing))


def get_or_create_import(conn, metadata: dict[str, Any] | None = None) -> int:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT import_id FROM raw.dataset_imports
            WHERE source_name = %s AND revision = %s
            """,
            (SOURCE_NAME, REVISION),
        )
        row = cur.fetchone()
        if row:
            import_id = row[0]
            cur.execute(
                """
                UPDATE raw.dataset_imports
                SET status = CASE WHEN status = 'completed' THEN status ELSE 'running' END,
                    import_started_at = COALESCE(import_started_at, now()),
                    downloaded_at = COALESCE(downloaded_at, now())
                WHERE import_id = %s
                """,
                (import_id,),
            )
            conn.commit()
            return import_id
        cur.execute(
            """
            INSERT INTO raw.dataset_imports (
                source_name, source_url, revision, license, snapshot_date,
                downloaded_at, import_started_at, status, notes, metadata
            )
            VALUES (%s, %s, %s, %s, %s, now(), now(), 'running', %s, %s::jsonb)
            RETURNING import_id
            """,
            (
                SOURCE_NAME,
                SOURCE_URL,
                REVISION,
                LICENSE,
                SNAPSHOT_DATE,
                "Pinned Hugging Face revision imported into the raw landing layer.",
                json.dumps(metadata or {"source_url": SOURCE_URL, "revision": REVISION}),
            ),
        )
        import_id = cur.fetchone()[0]
    conn.commit()
    return import_id


def file_state(conn, import_id: int, source_filename: str) -> dict[str, Any] | None:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT file_id, sha256, source_row_count, loaded_row_count, rows_committed, status
            FROM raw.dataset_import_files
            WHERE import_id = %s AND source_filename = %s
            """,
            (import_id, source_filename),
        )
        row = cur.fetchone()
    if row is None:
        return None
    return {
        "file_id": row[0],
        "sha256": row[1],
        "source_row_count": row[2],
        "loaded_row_count": row[3],
        "rows_committed": row[4],
        "status": row[5],
    }


def upsert_file_start(conn, import_id: int, info: dict[str, Any]) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO raw.dataset_import_files (
                import_id, source_filename, dataset_group, source_season, sha256,
                byte_size, source_row_count, loaded_row_count, rows_committed,
                status, started_at, error_message
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, 0, 0, 'in_progress', now(), NULL)
            ON CONFLICT (import_id, source_filename) DO UPDATE
            SET sha256 = EXCLUDED.sha256,
                byte_size = EXCLUDED.byte_size,
                source_row_count = EXCLUDED.source_row_count,
                status = CASE
                    WHEN raw.dataset_import_files.status = 'completed'
                         AND raw.dataset_import_files.sha256 = EXCLUDED.sha256
                    THEN raw.dataset_import_files.status
                    ELSE 'in_progress'
                END,
                started_at = COALESCE(raw.dataset_import_files.started_at, now()),
                error_message = NULL
            """,
            (
                import_id,
                info["source_filename"],
                info["dataset_group"],
                info["source_season"],
                info["sha256"],
                info["bytes"],
                info["rows"],
            ),
        )
    conn.commit()


def mark_file_error(conn, import_id: int, source_filename: str, message: str) -> None:
    conn.rollback()
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE raw.dataset_import_files
            SET status = 'failed', error_message = %s
            WHERE import_id = %s AND source_filename = %s
            """,
            (message[:2000], import_id, source_filename),
        )
    conn.commit()


def table_for_group(group: str) -> str:
    return {
        "events": "raw.polymarket_nba_events",
        "markets": "raw.polymarket_nba_markets",
        "prices": "raw.polymarket_nba_prices",
        "trades": "raw.polymarket_nba_trades",
    }[group]


def count_loaded(conn, group: str, source_filename: str) -> int:
    if group in {"prices", "trades"}:
        refuse_dropped_price_trade_tables(f"count_loaded({group})")
    with conn.cursor() as cur:
        cur.execute(
            f"SELECT count(*) FROM {table_for_group(group)} WHERE source_filename = %s",
            (source_filename,),
        )
        return int(cur.fetchone()[0])


def delete_file_rows(conn, group: str, source_filename: str, from_row: int = 0) -> None:
    if group in {"prices", "trades"}:
        refuse_dropped_price_trade_tables(f"delete_file_rows({group})")
    with conn.cursor() as cur:
        cur.execute(
            f"DELETE FROM {table_for_group(group)} WHERE source_filename = %s AND source_row_number >= %s",
            (source_filename, from_row),
        )


def iter_batches(path: Path, batch_size: int):
    parquet = pq.ParquetFile(path)
    offset = 0
    for batch in parquet.iter_batches(batch_size=batch_size):
        yield offset, batch
        offset += batch.num_rows


def column_pylist(batch: pa.RecordBatch, name: str) -> list[Any]:
    return batch.column(batch.schema.get_field_index(name)).to_pylist()


def timestamp_ns_list(batch: pa.RecordBatch, name: str) -> list[int | None]:
    column = batch.column(batch.schema.get_field_index(name))
    if pa.types.is_timestamp(column.type):
        values = column.cast(pa.int64()).to_pylist()
        unit = column.type.unit
        factor = {"s": 1_000_000_000, "ms": 1_000_000, "us": 1_000, "ns": 1}[unit]
        return [None if value is None else int(value) * factor for value in values]
    return [None] * batch.num_rows


def event_rows(batch: pa.RecordBatch, start: int, source_filename: str) -> list[list[Any]]:
    columns = {name: column_pylist(batch, name) for name in batch.schema.names}
    rows = []
    for index in range(batch.num_rows):
        start_date = columns["start_date"][index]
        end_date = columns["end_date"][index]
        closed_time = columns["closed_time"][index]
        rows.append(
            [
                columns["event_id"][index],
                columns["slug"][index],
                columns["title"][index],
                fmt_bool(columns["is_game"][index]),
                columns["series_id"][index],
                pg_text_array(columns["tags"][index]),
                start_date,
                end_date,
                fmt_ts(parse_source_timestamp(start_date)),
                fmt_ts(parse_source_timestamp(end_date)),
                fmt_bool(columns["closed"][index]),
                closed_time,
                fmt_ts(parse_source_timestamp(closed_time)),
                fmt_float(columns["volume"][index]),
                fmt_float(columns["liquidity"][index]),
                fmt_float(columns["open_interest"][index]),
                fmt_bool(columns["neg_risk"][index]),
                fmt_int(columns["n_markets"][index]),
                columns["description"][index],
                source_filename,
                start + index,
                REVISION,
            ]
        )
    return rows


def market_rows(batch: pa.RecordBatch, start: int, source_filename: str) -> list[list[Any]]:
    columns = {name: column_pylist(batch, name) for name in batch.schema.names}
    rows = []
    for index in range(batch.num_rows):
        game_start_time = columns["game_start_time"][index]
        created_at = columns["created_at"][index]
        start_date = columns["start_date"][index]
        end_date = columns["end_date"][index]
        closed_time = columns["closed_time"][index]
        rows.append(
            [
                columns["condition_id"][index],
                columns["market_id"][index],
                columns["event_id"][index],
                columns["event_slug"][index],
                columns["event_title"][index],
                columns["slug"][index],
                columns["question"][index],
                columns["group_item_title"][index],
                columns["market_type"][index],
                columns["player"][index],
                fmt_float(columns["line"][index]),
                pg_text_array(columns["outcomes"][index]),
                pg_text_array(columns["token_ids"][index]),
                pg_float_array(columns["final_prices"][index]),
                columns["winner"][index],
                fmt_bool(columns["closed"][index]),
                columns["resolution_status"][index],
                game_start_time,
                fmt_ts(parse_source_timestamp(game_start_time)),
                columns["season"][index],
                created_at,
                fmt_ts(parse_source_timestamp(created_at)),
                start_date,
                fmt_ts(parse_source_timestamp(start_date)),
                end_date,
                fmt_ts(parse_source_timestamp(end_date)),
                closed_time,
                fmt_ts(parse_source_timestamp(closed_time)),
                fmt_float(columns["volume"][index]),
                fmt_float(columns["volume_clob"][index]),
                fmt_float(columns["liquidity"][index]),
                fmt_bool(columns["neg_risk"][index]),
                columns["description"][index],
                columns["trades_coverage"][index],
                source_filename,
                start + index,
                REVISION,
            ]
        )
    return rows


def price_rows(
    batch: pa.RecordBatch,
    start: int,
    source_filename: str,
    skip_before: int,
) -> list[list[Any]]:
    condition_ids = column_pylist(batch, "condition_id")
    token_ids = column_pylist(batch, "token_id")
    fidelities = column_pylist(batch, "fidelity")
    prices = column_pylist(batch, "price")
    timestamps = timestamp_ns_list(batch, "timestamp")
    season = season_from_filename(source_filename) or "unknown"
    rows = []
    for index in range(batch.num_rows):
        source_row_number = start + index
        if source_row_number < skip_before:
            continue
        timestamp_ns = timestamps[index]
        timestamp_utc = ns_to_utc(timestamp_ns)
        stamp = fmt_ts(timestamp_utc)
        # timestamp_utc is the partition key and cannot be null. A missing source
        # timestamp stays null in timestamp/timestamp_ns and uses the epoch only
        # as the stored partition location.
        partition_stamp = stamp or "1970-01-01T00:00:00+00:00"
        rows.append(
            [
                source_filename,
                source_row_number,
                season,
                condition_ids[index],
                token_ids[index],
                fidelities[index],
                timestamp_ns,
                stamp,
                partition_stamp,
                fmt_float(prices[index]),
                REVISION,
            ]
        )
    return rows


def trade_rows(
    batch: pa.RecordBatch,
    start: int,
    source_filename: str,
    skip_before: int,
) -> list[list[Any]]:
    columns = {
        name: column_pylist(batch, name)
        for name in (
            "transaction_hash",
            "condition_id",
            "token_id",
            "outcome",
            "outcome_index",
            "side",
            "price",
            "size",
            "wallet",
        )
    }
    timestamps = timestamp_ns_list(batch, "timestamp")
    season = season_from_filename(source_filename) or "unknown"
    rows = []
    for index in range(batch.num_rows):
        source_row_number = start + index
        if source_row_number < skip_before:
            continue
        timestamp_ns = timestamps[index]
        timestamp_utc = ns_to_utc(timestamp_ns)
        stamp = fmt_ts(timestamp_utc)
        partition_stamp = stamp or "1970-01-01T00:00:00+00:00"
        rows.append(
            [
                source_filename,
                source_row_number,
                season,
                columns["transaction_hash"][index],
                columns["condition_id"][index],
                columns["token_id"][index],
                columns["outcome"][index],
                fmt_int(columns["outcome_index"][index]),
                columns["side"][index],
                fmt_float(columns["price"][index]),
                fmt_float(columns["size"][index]),
                timestamp_ns,
                stamp,
                partition_stamp,
                columns["wallet"][index],
                REVISION,
            ]
        )
    return rows


EVENT_COLUMNS = [
    "event_id",
    "slug",
    "title",
    "is_game",
    "series_id",
    "tags",
    "start_date",
    "end_date",
    "start_date_utc",
    "end_date_utc",
    "closed",
    "closed_time",
    "closed_time_utc",
    "volume",
    "liquidity",
    "open_interest",
    "neg_risk",
    "n_markets",
    "description",
    "source_filename",
    "source_row_number",
    "source_revision",
]

MARKET_COLUMNS = [
    "condition_id",
    "market_id",
    "event_id",
    "event_slug",
    "event_title",
    "slug",
    "question",
    "group_item_title",
    "market_type",
    "player",
    "line",
    "outcomes",
    "token_ids",
    "final_prices",
    "winner",
    "closed",
    "resolution_status",
    "game_start_time",
    "game_start_time_utc",
    "season",
    "created_at",
    "created_at_utc",
    "start_date",
    "start_date_utc",
    "end_date",
    "end_date_utc",
    "closed_time",
    "closed_time_utc",
    "volume",
    "volume_clob",
    "liquidity",
    "neg_risk",
    "description",
    "trades_coverage",
    "source_filename",
    "source_row_number",
    "source_revision",
]

PRICE_COLUMNS = [
    "source_filename",
    "source_row_number",
    "source_season",
    "condition_id",
    "token_id",
    "fidelity",
    "timestamp_ns",
    '"timestamp"',
    "timestamp_utc",
    "price",
    "source_revision",
]

TRADE_COLUMNS = [
    "source_filename",
    "source_row_number",
    "source_season",
    "transaction_hash",
    "condition_id",
    "token_id",
    "outcome",
    "outcome_index",
    "side",
    "price",
    "size",
    "timestamp_ns",
    '"timestamp"',
    "timestamp_utc",
    "wallet",
    "source_revision",
]


def import_small_file(conn, import_id: int, info: dict[str, Any]) -> None:
    source_filename = info["source_filename"]
    group = info["dataset_group"]
    state = file_state(conn, import_id, source_filename)
    loaded = count_loaded(conn, group, source_filename)
    if state and state["status"] == "completed" and state["sha256"] == info["sha256"] and loaded == info["rows"]:
        LOG.info("Skipping completed file %s (%s rows)", source_filename, loaded)
        return
    if state and state["sha256"] and state["sha256"] != info["sha256"] and state["status"] == "completed":
        raise RuntimeError(f"{source_filename} was imported from a different checksum.")

    LOG.info("Importing %s (%s rows)", source_filename, info["rows"])
    delete_file_rows(conn, group, source_filename, 0)
    inserted = 0
    path = local_path(source_filename)
    with conn.cursor() as cur:
        for start, batch in iter_batches(path, SMALL_BATCH):
            if group == "events":
                rows = event_rows(batch, start, source_filename)
                copy_rows(cur, "raw.polymarket_nba_events", EVENT_COLUMNS, rows)
            else:
                rows = market_rows(batch, start, source_filename)
                copy_rows(cur, "raw.polymarket_nba_markets", MARKET_COLUMNS, rows)
            inserted += len(rows)
        if inserted != info["rows"]:
            raise RuntimeError(f"{source_filename} produced {inserted} rows, expected {info['rows']}")
        cur.execute(
            f"SELECT count(*) FROM {table_for_group(group)} WHERE source_filename = %s",
            (source_filename,),
        )
        loaded = int(cur.fetchone()[0])
        if loaded != info["rows"]:
            raise RuntimeError(f"{source_filename} loaded {loaded} rows, expected {info['rows']}")
        cur.execute(
            """
            UPDATE raw.dataset_import_files
            SET loaded_row_count = %s,
                rows_committed = %s,
                status = 'completed',
                completed_at = now(),
                error_message = NULL
            WHERE import_id = %s AND source_filename = %s
            """,
            (loaded, loaded, import_id, source_filename),
        )
    conn.commit()
    LOG.info("Completed %s with %s rows", source_filename, loaded)


def import_large_file(conn, import_id: int, info: dict[str, Any]) -> None:
    refuse_dropped_price_trade_tables("import_large_file")
    source_filename = info["source_filename"]
    group = info["dataset_group"]
    state = file_state(conn, import_id, source_filename)
    loaded = count_loaded(conn, group, source_filename)
    if state and state["status"] == "completed" and state["sha256"] == info["sha256"] and loaded == info["rows"]:
        LOG.info("Skipping completed file %s (%s rows)", source_filename, loaded)
        return
    if state and state["sha256"] and state["sha256"] != info["sha256"]:
        raise RuntimeError(f"{source_filename} checksum differs from the recorded import.")

    resume_from = 0
    if state and state["status"] in {"in_progress", "failed"} and state["rows_committed"]:
        checkpoint = int(state["rows_committed"])
        if loaded == checkpoint:
            resume_from = checkpoint
            LOG.info("Resuming %s from row %s", source_filename, resume_from)
        elif loaded > checkpoint:
            LOG.warning(
                "Removing uncheckpointed rows for %s (database %s, checkpoint %s).",
                source_filename,
                loaded,
                checkpoint,
            )
            delete_file_rows(conn, group, source_filename, checkpoint)
            conn.commit()
            resume_from = checkpoint
            LOG.info("Resuming %s from row %s", source_filename, resume_from)
        else:
            LOG.warning(
                "Row count mismatch for %s (database %s, checkpoint %s); reloading file.",
                source_filename,
                loaded,
                checkpoint,
            )
            delete_file_rows(conn, group, source_filename, 0)
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE raw.dataset_import_files
                    SET rows_committed = 0, loaded_row_count = 0, status = 'in_progress'
                    WHERE import_id = %s AND source_filename = %s
                    """,
                    (import_id, source_filename),
                )
            conn.commit()
            resume_from = 0
    elif loaded and (state is None or state["status"] != "completed"):
        LOG.warning("Clearing partial rows for %s before reload.", source_filename)
        delete_file_rows(conn, group, source_filename, 0)
        conn.commit()

    LOG.info("Importing %s (%s rows)", source_filename, info["rows"])
    batch_size = PRICE_BATCH if group == "prices" else TRADE_BATCH
    table = "raw.polymarket_nba_prices" if group == "prices" else "raw.polymarket_nba_trades"
    columns = PRICE_COLUMNS if group == "prices" else TRADE_COLUMNS
    started = time.time()
    committed = resume_from
    path = local_path(source_filename)

    for start, batch in iter_batches(path, batch_size):
        batch_end = start + batch.num_rows
        if batch_end <= resume_from:
            continue
        if group == "prices":
            rows = price_rows(batch, start, source_filename, resume_from)
        else:
            rows = trade_rows(batch, start, source_filename, resume_from)
        with conn.cursor() as cur:
            copy_rows(cur, table, columns, rows)
            committed = batch_end
            cur.execute(
                """
                UPDATE raw.dataset_import_files
                SET loaded_row_count = %s,
                    rows_committed = %s,
                    status = 'in_progress'
                WHERE import_id = %s AND source_filename = %s
                """,
                (committed, committed, import_id, source_filename),
            )
        conn.commit()
        if committed == info["rows"] or committed % (batch_size * 5) < batch_size or committed - resume_from <= batch_size:
            elapsed = max(time.time() - started, 0.001)
            LOG.info(
                "%s progress %s/%s rows (%.0f rows/s)",
                source_filename,
                committed,
                info["rows"],
                (committed - resume_from) / elapsed,
            )

    loaded = count_loaded(conn, group, source_filename)
    if loaded != info["rows"]:
        raise RuntimeError(f"{source_filename} loaded {loaded} rows, expected {info['rows']}")
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE raw.dataset_import_files
            SET loaded_row_count = %s,
                rows_committed = %s,
                status = 'completed',
                completed_at = now(),
                error_message = NULL
            WHERE import_id = %s AND source_filename = %s
            """,
            (loaded, loaded, import_id, source_filename),
        )
    conn.commit()
    LOG.info("Completed %s with %s rows", source_filename, loaded)


def write_manifest(conn, import_id: int) -> Path:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT source_filename, dataset_group, source_season, sha256, byte_size,
                   source_row_count, loaded_row_count, status, started_at, completed_at, error_message
            FROM raw.dataset_import_files
            WHERE import_id = %s
            ORDER BY source_filename
            """,
            (import_id,),
        )
        files = []
        for row in cur.fetchall():
            files.append(
                {
                    "source_filename": row[0],
                    "dataset_group": row[1],
                    "source_season": row[2],
                    "sha256": row[3],
                    "byte_size": row[4],
                    "source_row_count": row[5],
                    "loaded_row_count": row[6],
                    "status": row[7],
                    "started_at": iso(row[8]) if row[8] else None,
                    "completed_at": iso(row[9]) if row[9] else None,
                    "error_message": row[10],
                }
            )
        cur.execute(
            """
            SELECT source_name, source_url, revision, license, snapshot_date,
                   downloaded_at, import_started_at, import_completed_at, status
            FROM raw.dataset_imports
            WHERE import_id = %s
            """,
            (import_id,),
        )
        meta = cur.fetchone()
    manifest = {
        "import_id": import_id,
        "source_name": meta[0],
        "source_url": meta[1],
        "revision": meta[2],
        "license": meta[3],
        "snapshot_date": meta[4].isoformat() if meta[4] else None,
        "downloaded_at": iso(meta[5]) if meta[5] else None,
        "import_started_at": iso(meta[6]) if meta[6] else None,
        "import_completed_at": iso(meta[7]) if meta[7] else None,
        "status": meta[8],
        "files": files,
    }
    REPORT_DIR.mkdir(parents=True, exist_ok=True)
    path = REPORT_DIR / "import_manifest.json"
    path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    return path


def acquire_lock(conn) -> None:
    with conn.cursor() as cur:
        cur.execute("SELECT pg_try_advisory_lock(%s)", (LOCK_KEY,))
        locked = cur.fetchone()[0]
    conn.commit()
    if not locked:
        raise RuntimeError("Another Polymarket NBA import is already running.")


def release_lock(conn) -> None:
    with conn.cursor() as cur:
        cur.execute("SELECT pg_advisory_unlock(%s)", (LOCK_KEY,))
    conn.commit()


def ordered_files() -> list[str]:
    files = parquet_files()
    order = {"events": 0, "markets": 1, "prices": 2, "trades": 3, "other": 4}
    return sorted(files, key=lambda name: (order.get(dataset_group(name), 9), name))


def run_import(dry_run: bool = False, skip_download: bool = False) -> None:
    if not dry_run:
        refuse_dropped_price_trade_tables("run_import")
    if not skip_download:
        ensure_local_files()
    else:
        missing = [name for name in EXPECTED_FILES if not local_path(name).exists()]
        if missing:
            raise RuntimeError("Missing local files: " + ", ".join(missing))

    inspections = [inspect_file(name) for name in ordered_files() if local_path(name).exists()]
    if dry_run:
        LOG.info("Dry run: inspecting %s files without writing market data.", len(inspections))
        for info in inspections:
            LOG.info(
                "DRY-RUN %s group=%s season=%s rows=%s bytes=%s sha256=%s",
                info["source_filename"],
                info["dataset_group"],
                info["source_season"],
                info["rows"],
                info["bytes"],
                info["sha256"],
            )
        REPORT_DIR.mkdir(parents=True, exist_ok=True)
        (REPORT_DIR / "dry_run_inspection.json").write_text(
            json.dumps(
                {
                    "revision": REVISION,
                    "source_url": SOURCE_URL,
                    "license": LICENSE,
                    "snapshot_date": SNAPSHOT_DATE.isoformat(),
                    "files": inspections,
                },
                indent=2,
            )
            + "\n",
            encoding="utf-8",
        )
        return

    apply_migrations(include_indexes=False)
    conn = connect()
    import_id = None
    try:
        acquire_lock(conn)
        with conn.cursor() as cur:
            cur.execute("SET synchronous_commit = off")
            cur.execute("SET work_mem = '64MB'")
        conn.commit()
        metadata_path = REPORT_DIR / "source_metadata.json"
        metadata = json.loads(metadata_path.read_text(encoding="utf-8")) if metadata_path.exists() else None
        import_id = get_or_create_import(conn, metadata)
        for info in inspections:
            upsert_file_start(conn, import_id, info)
            try:
                if info["dataset_group"] in {"events", "markets"}:
                    import_small_file(conn, import_id, info)
                elif info["dataset_group"] in {"prices", "trades"}:
                    import_large_file(conn, import_id, info)
                else:
                    LOG.warning("Skipping unsupported file %s", info["source_filename"])
            except Exception as exc:
                mark_file_error(conn, import_id, info["source_filename"], str(exc))
                raise
        LOG.info("Creating query indexes after bulk load.")
        conn.commit()
        apply_migrations(include_indexes=True)
        with conn.cursor() as cur:
            cur.execute("SET maintenance_work_mem = '512MB'")
            cur.execute("ANALYZE raw.polymarket_nba_events")
            cur.execute("ANALYZE raw.polymarket_nba_markets")
            cur.execute("ANALYZE raw.polymarket_nba_prices")
            cur.execute("ANALYZE raw.polymarket_nba_trades")
            cur.execute(
                """
                UPDATE raw.dataset_imports
                SET status = 'completed', import_completed_at = now()
                WHERE import_id = %s
                """,
                (import_id,),
            )
        conn.commit()
        manifest_path = write_manifest(conn, import_id)
        LOG.info("Wrote import manifest to %s", manifest_path)
    finally:
        try:
            release_lock(conn)
        except Exception:
            pass
        conn.close()


def print_status() -> None:
    conn = connect()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT EXISTS (
                    SELECT 1 FROM information_schema.tables
                    WHERE table_schema = 'raw' AND table_name = 'dataset_imports'
                )
                """
            )
            if not cur.fetchone()[0]:
                print("No import metadata tables exist yet.")
                return
            cur.execute(
                """
                SELECT import_id, source_name, revision, status, import_started_at, import_completed_at
                FROM raw.dataset_imports
                ORDER BY import_id
                """
            )
            imports = cur.fetchall()
            if not imports:
                print("No dataset imports have been recorded.")
                return
            for item in imports:
                print(
                    f"import_id={item[0]} source={item[1]} revision={item[2]} "
                    f"status={item[3]} started={item[4]} completed={item[5]}"
                )
                cur.execute(
                    """
                    SELECT source_filename, status, source_row_count, loaded_row_count, rows_committed, error_message
                    FROM raw.dataset_import_files
                    WHERE import_id = %s
                    ORDER BY source_filename
                    """,
                    (item[0],),
                )
                for row in cur.fetchall():
                    print(
                        f"  {row[0]} status={row[1]} source_rows={row[2]} "
                        f"loaded={row[3]} committed={row[4]} error={row[5] or ''}"
                    )
            for table in (
                "raw.polymarket_nba_events",
                "raw.polymarket_nba_markets",
                "raw.polymarket_nba_prices",
                "raw.polymarket_nba_trades",
            ):
                cur.execute(
                    """
                    SELECT EXISTS (
                        SELECT 1 FROM information_schema.tables
                        WHERE table_schema = %s AND table_name = %s
                    )
                    """,
                    tuple(table.split(".")),
                )
                if cur.fetchone()[0]:
                    cur.execute(f"SELECT count(*) FROM {table}")
                    print(f"{table}: {cur.fetchone()[0]} rows")
    finally:
        conn.close()


def fetch_all(cur, sql: str, params: tuple[Any, ...] | None = None) -> list[tuple[Any, ...]]:
    cur.execute(sql, params)
    return cur.fetchall()


def _key_digest(values: tuple[Any, ...]) -> bytes:
    hasher = hashlib.blake2b(digest_size=16)
    for value in values:
        if value is None:
            hasher.update(b"N")
        elif isinstance(value, bool):
            hasher.update(b"B1" if value else b"B0")
        elif isinstance(value, float):
            hasher.update(b"F")
            hasher.update(struct.pack("<d", float(value)))
        elif isinstance(value, int):
            hasher.update(b"I")
            hasher.update(str(value).encode("ascii"))
            hasher.update(b";")
        elif isinstance(value, datetime):
            hasher.update(b"T")
            hasher.update(value.isoformat().encode("utf-8"))
            hasher.update(b";")
        else:
            encoded = str(value).encode("utf-8")
            hasher.update(b"S")
            hasher.update(len(encoded).to_bytes(4, "little"))
            hasher.update(encoded)
    return hasher.digest()


def _write_hashes(path: Path, keys: Iterable[tuple[Any, ...]]) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    count = 0
    buffer = bytearray()
    with path.open("wb") as handle:
        for key in keys:
            buffer.extend(_key_digest(key))
            count += 1
            if len(buffer) >= 8 * 1024 * 1024:
                handle.write(buffer)
                buffer.clear()
        if buffer:
            handle.write(buffer)
    return count


def _duplicate_hashes(path: Path) -> set[bytes]:
    import numpy as np

    data = np.fromfile(path, dtype="V16")
    if data.size < 2:
        return set()
    data.sort()
    repeated = data[1:] == data[:-1]
    if not bool(repeated.any()):
        return set()
    return {bytes(item) for item in data[1:][repeated].tolist()}


def count_key_duplicates(label: str, key_factory) -> tuple[int, int]:
    hash_path = Path("/tmp/tradelab-validate-hashes.bin")
    LOG.info("Counting duplicates for %s", label)
    total = _write_hashes(hash_path, key_factory())
    candidates = _duplicate_hashes(hash_path)
    hash_path.unlink(missing_ok=True)
    if not candidates:
        LOG.info("%s: no duplicate keys across %s rows", label, total)
        return 0, 0
    counts: dict[tuple[Any, ...], int] = {}
    for key in key_factory():
        if _key_digest(key) in candidates:
            counts[key] = counts.get(key, 0) + 1
    groups = 0
    extra = 0
    for count in counts.values():
        if count > 1:
            groups += 1
            extra += count - 1
    LOG.info("%s: duplicate_groups=%s extra_rows=%s", label, groups, extra)
    return groups, extra


def iter_source_price_keys(include_price: bool) -> Iterable[tuple[Any, ...]]:
    for name in ordered_files():
        if dataset_group(name) != "prices":
            continue
        for _start, batch in iter_batches(local_path(name), 100_000):
            conditions = column_pylist(batch, "condition_id")
            tokens = column_pylist(batch, "token_id")
            fidelities = column_pylist(batch, "fidelity")
            stamps = timestamp_ns_list(batch, "timestamp")
            prices = column_pylist(batch, "price") if include_price else None
            for index in range(batch.num_rows):
                if include_price:
                    yield (conditions[index], tokens[index], fidelities[index], stamps[index], prices[index])
                else:
                    yield (conditions[index], tokens[index], fidelities[index], stamps[index])


def iter_source_trade_keys(exact: bool) -> Iterable[tuple[Any, ...]]:
    for name in ordered_files():
        if dataset_group(name) != "trades":
            continue
        for _start, batch in iter_batches(local_path(name), 100_000):
            hashes = column_pylist(batch, "transaction_hash")
            if not exact:
                for value in hashes:
                    yield (value,)
                continue
            conditions = column_pylist(batch, "condition_id")
            tokens = column_pylist(batch, "token_id")
            outcomes = column_pylist(batch, "outcome")
            outcome_indexes = column_pylist(batch, "outcome_index")
            sides = column_pylist(batch, "side")
            prices = column_pylist(batch, "price")
            sizes = column_pylist(batch, "size")
            stamps = timestamp_ns_list(batch, "timestamp")
            wallets = column_pylist(batch, "wallet")
            for index in range(batch.num_rows):
                yield (
                    hashes[index],
                    conditions[index],
                    tokens[index],
                    outcomes[index],
                    outcome_indexes[index],
                    sides[index],
                    prices[index],
                    sizes[index],
                    stamps[index],
                    wallets[index],
                )


def iter_database_keys(conn, sql: str, cursor_name: str) -> Iterable[tuple[Any, ...]]:
    with conn.cursor(name=cursor_name) as cur:
        cur.itersize = 50_000
        cur.execute(sql)
        while True:
            rows = cur.fetchmany(50_000)
            if not rows:
                break
            for row in rows:
                yield tuple(row)


def normalize_timestamp(value: Any) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)
    return None


def validate_import() -> dict[str, Any]:
    refuse_dropped_price_trade_tables("validate_import")
    import duckdb

    ensure_local_files()
    source = duckdb.connect()
    Path("/tmp/tradelab-duckdb-tmp").mkdir(parents=True, exist_ok=True)
    source.execute("SET temp_directory='/tmp/tradelab-duckdb-tmp'")
    source.execute("SET memory_limit='6GB'")
    source.execute("SET threads=2")
    source.execute("SET preserve_insertion_order=false")
    LOG.info("Validating source Parquet files against PostgreSQL.")
    source_files = []
    for name in ordered_files():
        path = local_path(name)
        rows = pq.ParquetFile(path).metadata.num_rows
        source_files.append(
            {
                "source_filename": name,
                "dataset_group": dataset_group(name),
                "source_season": season_from_filename(name),
                "source_rows": rows,
                "sha256": sha256_file(path),
                "bytes": path.stat().st_size,
            }
        )

    price_files = [str(local_path(name)) for name in ordered_files() if dataset_group(name) == "prices"]
    trade_files = [str(local_path(name)) for name in ordered_files() if dataset_group(name) == "trades"]
    prices_glob = "[" + ", ".join("'" + path.replace("'", "''") + "'" for path in price_files) + "]"
    trades_glob = "[" + ", ".join("'" + path.replace("'", "''") + "'" for path in trade_files) + "]"
    markets_path = str(local_path("data/markets.parquet"))
    events_path = str(local_path("data/events.parquet"))

    source_price_groups = source.execute(
        f"""
        SELECT regexp_extract(filename, 'prices-([^.]+)\\.parquet', 1) AS season,
               fidelity,
               count(*) AS rows
        FROM read_parquet({prices_glob}, filename=true)
        GROUP BY 1, 2
        ORDER BY 1, 2
        """
    ).fetchall()
    source_trade_groups = source.execute(
        f"""
        SELECT regexp_extract(filename, 'trades-([^.]+)\\.parquet', 1) AS season,
               count(*) AS rows
        FROM read_parquet({trades_glob}, filename=true)
        GROUP BY 1
        ORDER BY 1
        """
    ).fetchall()
    source_price_range = source.execute(
        f"SELECT min(timestamp), max(timestamp), count(*) FROM read_parquet({prices_glob})"
    ).fetchone()
    source_trade_range = source.execute(
        f"SELECT min(timestamp), max(timestamp), count(*) FROM read_parquet({trades_glob})"
    ).fetchone()
    source_price_dups = count_key_duplicates("source price keys", lambda: iter_source_price_keys(False))
    source_price_exact_dups = count_key_duplicates("source price rows", lambda: iter_source_price_keys(True))
    source_trade_hash_dups = count_key_duplicates("source trade hashes", lambda: iter_source_trade_keys(False))
    source_trade_exact_dups = count_key_duplicates("source trade rows", lambda: iter_source_trade_keys(True))
    source_nulls = {
        "events_null_event_id": source.execute(
            f"SELECT count(*) FROM read_parquet('{events_path}') WHERE event_id IS NULL OR event_id = ''"
        ).fetchone()[0],
        "markets_null_condition_id": source.execute(
            f"SELECT count(*) FROM read_parquet('{markets_path}') WHERE condition_id IS NULL"
        ).fetchone()[0],
        "markets_empty_condition_id": source.execute(
            f"SELECT count(*) FROM read_parquet('{markets_path}') WHERE condition_id = ''"
        ).fetchone()[0],
        "prices_null_condition_id": source.execute(
            f"SELECT count(*) FROM read_parquet({prices_glob}) WHERE condition_id IS NULL OR condition_id = ''"
        ).fetchone()[0],
        "prices_null_token_id": source.execute(
            f"SELECT count(*) FROM read_parquet({prices_glob}) WHERE token_id IS NULL OR token_id = ''"
        ).fetchone()[0],
        "prices_null_timestamp": source.execute(
            f"SELECT count(*) FROM read_parquet({prices_glob}) WHERE timestamp IS NULL"
        ).fetchone()[0],
        "trades_null_transaction_hash": source.execute(
            f"SELECT count(*) FROM read_parquet({trades_glob}) WHERE transaction_hash IS NULL OR transaction_hash = ''"
        ).fetchone()[0],
        "trades_null_condition_id": source.execute(
            f"SELECT count(*) FROM read_parquet({trades_glob}) WHERE condition_id IS NULL OR condition_id = ''"
        ).fetchone()[0],
        "trades_null_token_id": source.execute(
            f"SELECT count(*) FROM read_parquet({trades_glob}) WHERE token_id IS NULL OR token_id = ''"
        ).fetchone()[0],
        "trades_null_timestamp": source.execute(
            f"SELECT count(*) FROM read_parquet({trades_glob}) WHERE timestamp IS NULL"
        ).fetchone()[0],
    }
    source_price_orphans = source.execute(
        f"""
        SELECT count(*)
        FROM read_parquet({prices_glob}) p
        ANTI JOIN read_parquet('{markets_path}') m USING (condition_id)
        """
    ).fetchone()[0]
    source_trade_orphans = source.execute(
        f"""
        SELECT count(*)
        FROM read_parquet({trades_glob}) t
        ANTI JOIN read_parquet('{markets_path}') m USING (condition_id)
        """
    ).fetchone()[0]
    source_market_orphans = source.execute(
        f"""
        SELECT count(*)
        FROM read_parquet('{markets_path}') m
        ANTI JOIN read_parquet('{events_path}') e USING (event_id)
        """
    ).fetchone()[0]
    source_price_tokens = source.execute(
        f"""
        SELECT
            count(*) AS price_rows,
            sum(CASE WHEN m.condition_id IS NOT NULL AND p.token_id = m.token_ids[1] THEN 1 ELSE 0 END) AS matches_first_token,
            sum(CASE WHEN m.condition_id IS NOT NULL AND list_contains(m.token_ids, p.token_id)
                      AND (m.token_ids[1] IS DISTINCT FROM p.token_id) THEN 1 ELSE 0 END) AS matches_other_token,
            sum(CASE WHEN m.condition_id IS NOT NULL AND NOT list_contains(m.token_ids, p.token_id) THEN 1 ELSE 0 END) AS token_not_on_market
        FROM read_parquet({prices_glob}) p
        LEFT JOIN read_parquet('{markets_path}') m USING (condition_id)
        """
    ).fetchone()
    source_trade_tokens = source.execute(
        f"""
        SELECT
            count(*) AS trade_rows,
            sum(CASE WHEN m.condition_id IS NOT NULL AND list_contains(m.token_ids, t.token_id) THEN 1 ELSE 0 END) AS token_in_market,
            sum(CASE WHEN m.condition_id IS NOT NULL AND NOT list_contains(m.token_ids, t.token_id) THEN 1 ELSE 0 END) AS token_not_on_market,
            sum(CASE WHEN m.condition_id IS NOT NULL
                      AND t.outcome_index >= 0
                      AND t.outcome_index < len(m.token_ids)
                      AND m.token_ids[t.outcome_index + 1] = t.token_id THEN 1 ELSE 0 END) AS token_matches_outcome_index
        FROM read_parquet({trades_glob}) t
        LEFT JOIN read_parquet('{markets_path}') m USING (condition_id)
        """
    ).fetchone()

    conn = connect()
    try:
        with conn.cursor() as cur:
            cur.execute("SET work_mem = '256MB'")
            cur.execute("SET statement_timeout = 0")
            db_counts = {
                "events": fetch_all(cur, "SELECT count(*) FROM raw.polymarket_nba_events")[0][0],
                "markets": fetch_all(cur, "SELECT count(*) FROM raw.polymarket_nba_markets")[0][0],
                "prices": fetch_all(cur, "SELECT count(*) FROM raw.polymarket_nba_prices")[0][0],
                "trades": fetch_all(cur, "SELECT count(*) FROM raw.polymarket_nba_trades")[0][0],
            }
            db_file_counts = {}
            for table, group in (
                ("raw.polymarket_nba_events", "events"),
                ("raw.polymarket_nba_markets", "markets"),
                ("raw.polymarket_nba_prices", "prices"),
                ("raw.polymarket_nba_trades", "trades"),
            ):
                for filename, count in fetch_all(
                    cur, f"SELECT source_filename, count(*) FROM {table} GROUP BY 1"
                ):
                    db_file_counts[filename] = int(count)

            db_price_groups = fetch_all(
                cur,
                """
                SELECT source_season, fidelity, count(*)
                FROM raw.polymarket_nba_prices
                GROUP BY 1, 2
                ORDER BY 1, 2
                """,
            )
            db_trade_groups = fetch_all(
                cur,
                """
                SELECT source_season, count(*)
                FROM raw.polymarket_nba_trades
                GROUP BY 1
                ORDER BY 1
                """,
            )
            db_price_range = fetch_all(
                cur,
                "SELECT min(timestamp_utc), max(timestamp_utc), count(*) FROM raw.polymarket_nba_prices",
            )[0]
            db_trade_range = fetch_all(
                cur,
                "SELECT min(timestamp_utc), max(timestamp_utc), count(*) FROM raw.polymarket_nba_trades",
            )[0]
            LOG.info("Counting database price-key duplicates.")
            db_price_dups = count_key_duplicates(
                "database price keys",
                lambda: iter_database_keys(
                    conn,
                    """
                    SELECT condition_id, token_id, fidelity, timestamp_ns
                    FROM raw.polymarket_nba_prices
                    """,
                    "validate_price_dups",
                ),
            )
            LOG.info("Counting database trade-hash duplicates.")
            db_trade_hash_dups = count_key_duplicates(
                "database trade hashes",
                lambda: iter_database_keys(
                    conn,
                    "SELECT transaction_hash FROM raw.polymarket_nba_trades",
                    "validate_trade_dups",
                ),
            )
            db_nulls = {
                "events_null_event_id": fetch_all(
                    cur, "SELECT count(*) FROM raw.polymarket_nba_events WHERE event_id IS NULL OR event_id = ''"
                )[0][0],
                "markets_null_condition_id": fetch_all(
                    cur, "SELECT count(*) FROM raw.polymarket_nba_markets WHERE condition_id IS NULL"
                )[0][0],
                "markets_empty_condition_id": fetch_all(
                    cur, "SELECT count(*) FROM raw.polymarket_nba_markets WHERE condition_id = ''"
                )[0][0],
                "prices_null_condition_id": fetch_all(
                    cur,
                    "SELECT count(*) FROM raw.polymarket_nba_prices WHERE condition_id IS NULL OR condition_id = ''",
                )[0][0],
                "prices_null_token_id": fetch_all(
                    cur,
                    "SELECT count(*) FROM raw.polymarket_nba_prices WHERE token_id IS NULL OR token_id = ''",
                )[0][0],
                "prices_null_timestamp": fetch_all(
                    cur, 'SELECT count(*) FROM raw.polymarket_nba_prices WHERE "timestamp" IS NULL'
                )[0][0],
                "trades_null_transaction_hash": fetch_all(
                    cur,
                    "SELECT count(*) FROM raw.polymarket_nba_trades WHERE transaction_hash IS NULL OR transaction_hash = ''",
                )[0][0],
                "trades_null_condition_id": fetch_all(
                    cur,
                    "SELECT count(*) FROM raw.polymarket_nba_trades WHERE condition_id IS NULL OR condition_id = ''",
                )[0][0],
                "trades_null_token_id": fetch_all(
                    cur,
                    "SELECT count(*) FROM raw.polymarket_nba_trades WHERE token_id IS NULL OR token_id = ''",
                )[0][0],
                "trades_null_timestamp": fetch_all(
                    cur, 'SELECT count(*) FROM raw.polymarket_nba_trades WHERE "timestamp" IS NULL'
                )[0][0],
            }
            db_price_orphans = fetch_all(
                cur,
                """
                SELECT count(*)
                FROM raw.polymarket_nba_prices p
                WHERE NOT EXISTS (
                    SELECT 1 FROM raw.polymarket_nba_markets m WHERE m.condition_id = p.condition_id
                )
                """,
            )[0][0]
            db_trade_orphans = fetch_all(
                cur,
                """
                SELECT count(*)
                FROM raw.polymarket_nba_trades t
                WHERE NOT EXISTS (
                    SELECT 1 FROM raw.polymarket_nba_markets m WHERE m.condition_id = t.condition_id
                )
                """,
            )[0][0]
            db_market_orphans = fetch_all(
                cur,
                """
                SELECT count(*)
                FROM raw.polymarket_nba_markets m
                WHERE NOT EXISTS (
                    SELECT 1 FROM raw.polymarket_nba_events e WHERE e.event_id = m.event_id
                )
                """,
            )[0][0]
            db_price_tokens = fetch_all(
                cur,
                """
                SELECT
                    count(*) AS price_rows,
                    count(*) FILTER (WHERE m.condition_id IS NOT NULL AND p.token_id = m.token_ids[1]) AS matches_first_token,
                    count(*) FILTER (
                        WHERE m.condition_id IS NOT NULL
                          AND p.token_id = ANY (m.token_ids)
                          AND m.token_ids[1] IS DISTINCT FROM p.token_id
                    ) AS matches_other_token,
                    count(*) FILTER (
                        WHERE m.condition_id IS NOT NULL
                          AND (m.token_ids IS NULL OR NOT (p.token_id = ANY (m.token_ids)))
                    ) AS token_not_on_market
                FROM raw.polymarket_nba_prices p
                LEFT JOIN raw.polymarket_nba_markets m ON m.condition_id = p.condition_id
                """,
            )[0]
            db_trade_tokens = fetch_all(
                cur,
                """
                SELECT
                    count(*) AS trade_rows,
                    count(*) FILTER (WHERE m.condition_id IS NOT NULL AND t.token_id = ANY (m.token_ids)) AS token_in_market,
                    count(*) FILTER (
                        WHERE m.condition_id IS NOT NULL
                          AND (m.token_ids IS NULL OR NOT (t.token_id = ANY (m.token_ids)))
                    ) AS token_not_on_market,
                    count(*) FILTER (
                        WHERE m.condition_id IS NOT NULL
                          AND t.outcome_index IS NOT NULL
                          AND t.outcome_index >= 0
                          AND t.outcome_index < coalesce(array_length(m.token_ids, 1), 0)
                          AND m.token_ids[t.outcome_index + 1] = t.token_id
                    ) AS token_matches_outcome_index
                FROM raw.polymarket_nba_trades t
                LEFT JOIN raw.polymarket_nba_markets m ON m.condition_id = t.condition_id
                """,
            )[0]
            coverage = fetch_all(
                cur,
                """
                SELECT trades_coverage, count(*)
                FROM raw.polymarket_nba_markets
                GROUP BY 1
                ORDER BY 1
                """,
            )
            game_counts = fetch_all(
                cur,
                """
                SELECT is_game, count(*)
                FROM raw.polymarket_nba_events
                GROUP BY 1
                ORDER BY 1
                """,
            )
    finally:
        conn.close()

    file_comparisons = []
    counts_match = True
    for item in source_files:
        db_rows = db_file_counts.get(item["source_filename"], 0)
        matched = db_rows == item["source_rows"]
        counts_match = counts_match and matched
        file_comparisons.append({**item, "database_rows": db_rows, "match": matched})

    source_totals = {
        "events": sum(item["source_rows"] for item in source_files if item["dataset_group"] == "events"),
        "markets": sum(item["source_rows"] for item in source_files if item["dataset_group"] == "markets"),
        "prices": sum(item["source_rows"] for item in source_files if item["dataset_group"] == "prices"),
        "trades": sum(item["source_rows"] for item in source_files if item["dataset_group"] == "trades"),
    }
    totals_match = all(source_totals[key] == db_counts[key] for key in source_totals)
    expected_hashes: dict[str, str] = {}
    metadata_path = REPORT_DIR / "source_metadata.json"
    if metadata_path.exists():
        metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
        expected_hashes = {item["path"]: item["sha256"] for item in metadata.get("files", [])}
    checksum_mismatches = [
        item["source_filename"]
        for item in source_files
        if expected_hashes.get(item["source_filename"]) and expected_hashes[item["source_filename"]] != item["sha256"]
    ]
    source_price_group_map = {(row[0], row[1]): int(row[2]) for row in source_price_groups}
    database_price_group_map = {(row[0], row[1]): int(row[2]) for row in db_price_groups}
    source_trade_group_map = {row[0]: int(row[1]) for row in source_trade_groups}
    database_trade_group_map = {row[0]: int(row[1]) for row in db_trade_groups}
    groups_match = source_price_group_map == database_price_group_map and source_trade_group_map == database_trade_group_map
    ranges_match = (
        normalize_timestamp(source_price_range[0]) == normalize_timestamp(db_price_range[0])
        and normalize_timestamp(source_price_range[1]) == normalize_timestamp(db_price_range[1])
        and normalize_timestamp(source_trade_range[0]) == normalize_timestamp(db_trade_range[0])
        and normalize_timestamp(source_trade_range[1]) == normalize_timestamp(db_trade_range[1])
    )
    nulls_match = all(int(source_nulls[key]) == int(db_nulls[key]) for key in source_nulls)
    referential_match = (
        int(source_price_orphans) == int(db_price_orphans)
        and int(source_trade_orphans) == int(db_trade_orphans)
        and int(source_market_orphans) == int(db_market_orphans)
    )
    tokens_match = (
        tuple(int(value or 0) for value in source_price_tokens) == tuple(int(value or 0) for value in db_price_tokens)
        and tuple(int(value or 0) for value in source_trade_tokens) == tuple(int(value or 0) for value in db_trade_tokens)
    )
    duplicates_match = (
        tuple(int(value) for value in source_price_dups) == tuple(int(value) for value in db_price_dups)
        and tuple(int(value) for value in source_trade_hash_dups) == tuple(int(value) for value in db_trade_hash_dups)
    )
    checks_match = (
        totals_match
        and counts_match
        and not checksum_mismatches
        and groups_match
        and ranges_match
        and nulls_match
        and referential_match
        and tokens_match
        and duplicates_match
    )

    report = {
        "generated_at": iso(utc_now()),
        "source_url": SOURCE_URL,
        "revision": REVISION,
        "license": LICENSE,
        "snapshot_date": SNAPSHOT_DATE.isoformat(),
        "source_totals": source_totals,
        "database_totals": {key: int(value) for key, value in db_counts.items()},
        "totals_match": totals_match,
        "file_counts_match": counts_match,
        "checksum_mismatches": checksum_mismatches,
        "groups_match": groups_match,
        "timestamp_ranges_match": ranges_match,
        "null_counts_match": nulls_match,
        "referential_counts_match": referential_match,
        "token_consistency_match": tokens_match,
        "duplicate_counts_match": duplicates_match,
        "files": file_comparisons,
        "source_prices_by_season_fidelity": [
            {"season": row[0], "fidelity": row[1], "rows": int(row[2])} for row in source_price_groups
        ],
        "database_prices_by_season_fidelity": [
            {"season": row[0], "fidelity": row[1], "rows": int(row[2])} for row in db_price_groups
        ],
        "source_trades_by_season": [
            {"season": row[0], "rows": int(row[1])} for row in source_trade_groups
        ],
        "database_trades_by_season": [
            {"season": row[0], "rows": int(row[1])} for row in db_trade_groups
        ],
        "source_price_timestamp_range": {
            "min": str(source_price_range[0]),
            "max": str(source_price_range[1]),
            "rows": int(source_price_range[2]),
        },
        "database_price_timestamp_range": {
            "min": iso(db_price_range[0]) if db_price_range[0] else None,
            "max": iso(db_price_range[1]) if db_price_range[1] else None,
            "rows": int(db_price_range[2]),
        },
        "source_trade_timestamp_range": {
            "min": str(source_trade_range[0]),
            "max": str(source_trade_range[1]),
            "rows": int(source_trade_range[2]),
        },
        "database_trade_timestamp_range": {
            "min": iso(db_trade_range[0]) if db_trade_range[0] else None,
            "max": iso(db_trade_range[1]) if db_trade_range[1] else None,
            "rows": int(db_trade_range[2]),
        },
        "duplicates": {
            "source_price_key_duplicate_groups": int(source_price_dups[0]),
            "source_price_key_extra_rows": int(source_price_dups[1]),
            "source_price_exact_duplicate_groups": int(source_price_exact_dups[0]),
            "source_price_exact_extra_rows": int(source_price_exact_dups[1]),
            "database_price_key_duplicate_groups": int(db_price_dups[0]),
            "database_price_key_extra_rows": int(db_price_dups[1]),
            "source_trade_hash_duplicate_groups": int(source_trade_hash_dups[0]),
            "source_trade_hash_extra_rows": int(source_trade_hash_dups[1]),
            "source_trade_exact_duplicate_groups": int(source_trade_exact_dups[0]),
            "source_trade_exact_extra_rows": int(source_trade_exact_dups[1]),
            "database_trade_hash_duplicate_groups": int(db_trade_hash_dups[0]),
            "database_trade_hash_extra_rows": int(db_trade_hash_dups[1]),
        },
        "source_nulls": {key: int(value) for key, value in source_nulls.items()},
        "database_nulls": {key: int(value) for key, value in db_nulls.items()},
        "referential_checks": {
            "source_prices_unknown_markets": int(source_price_orphans),
            "database_prices_unknown_markets": int(db_price_orphans),
            "source_trades_unknown_markets": int(source_trade_orphans),
            "database_trades_unknown_markets": int(db_trade_orphans),
            "source_markets_unknown_events": int(source_market_orphans),
            "database_markets_unknown_events": int(db_market_orphans),
        },
        "token_consistency": {
            "source_prices": {
                "price_rows": int(source_price_tokens[0]),
                "matches_first_token": int(source_price_tokens[1] or 0),
                "matches_other_token": int(source_price_tokens[2] or 0),
                "token_not_on_market": int(source_price_tokens[3] or 0),
            },
            "database_prices": {
                "price_rows": int(db_price_tokens[0]),
                "matches_first_token": int(db_price_tokens[1] or 0),
                "matches_other_token": int(db_price_tokens[2] or 0),
                "token_not_on_market": int(db_price_tokens[3] or 0),
            },
            "source_trades": {
                "trade_rows": int(source_trade_tokens[0]),
                "token_in_market": int(source_trade_tokens[1] or 0),
                "token_not_on_market": int(source_trade_tokens[2] or 0),
                "token_matches_outcome_index": int(source_trade_tokens[3] or 0),
            },
            "database_trades": {
                "trade_rows": int(db_trade_tokens[0]),
                "token_in_market": int(db_trade_tokens[1] or 0),
                "token_not_on_market": int(db_trade_tokens[2] or 0),
                "token_matches_outcome_index": int(db_trade_tokens[3] or 0),
            },
        },
        "market_trades_coverage": [{"trades_coverage": row[0], "markets": int(row[1])} for row in coverage],
        "event_game_counts": [{"is_game": row[0], "events": int(row[1])} for row in game_counts],
        "limitations": [
            "Price history contains the first outcome token for each market. Opposite-token prices were not generated.",
            "Minute fidelity does not guarantee an observation for every minute. Missing timestamps were not filled.",
            "Trade history can be complete, capped, or absent. markets.trades_coverage preserves that status.",
            "transaction_hash is not used as a uniqueness constraint.",
            "One market has an empty condition_id and empty token_ids; the row was preserved.",
        ],
        "success": checks_match,
    }
    REPORT_DIR.mkdir(parents=True, exist_ok=True)
    (REPORT_DIR / "validation_report.json").write_text(json.dumps(report, indent=2, default=str) + "\n", encoding="utf-8")
    write_validation_markdown(report)
    if not report["success"]:
        raise RuntimeError("Validation found differences between source Parquet and PostgreSQL. See reports/polymarket-nba/validation_report.json")
    LOG.info("Validation succeeded. Source and database checks match.")
    return report


def write_validation_markdown(report: dict[str, Any]) -> None:
    lines = [
        "# Polymarket NBA import validation",
        "",
        f"Generated at `{report['generated_at']}`.",
        "",
        f"- Source: {report['source_url']}",
        f"- Revision: `{report['revision']}`",
        f"- License: `{report['license']}`",
        f"- Snapshot date: `{report['snapshot_date']}`",
        f"- Totals match: `{report['totals_match']}`",
        f"- File counts match: `{report['file_counts_match']}`",
        f"- Checksum mismatches: `{report['checksum_mismatches']}`",
        f"- Season and fidelity groups match: `{report['groups_match']}`",
        f"- Timestamp ranges match: `{report['timestamp_ranges_match']}`",
        f"- Null counts match: `{report['null_counts_match']}`",
        f"- Referential counts match: `{report['referential_counts_match']}`",
        f"- Token consistency match: `{report['token_consistency_match']}`",
        f"- Duplicate counts match: `{report['duplicate_counts_match']}`",
        f"- Success: `{report['success']}`",
        "",
        "## Totals",
        "",
        "| Group | Source rows | Database rows |",
        "| --- | ---: | ---: |",
    ]
    for key in ("events", "markets", "prices", "trades"):
        lines.append(
            f"| {key} | {report['source_totals'][key]} | {report['database_totals'][key]} |"
        )
    lines += ["", "## File row counts", "", "| File | Source rows | Database rows | Match |", "| --- | ---: | ---: | --- |"]
    for item in report["files"]:
        lines.append(
            f"| `{item['source_filename']}` | {item['source_rows']} | {item['database_rows']} | {item['match']} |"
        )
    lines += ["", "## Prices by season and fidelity", "", "| Season | Fidelity | Source rows | Database rows |", "| --- | --- | ---: | ---: |"]
    db_price = {(row["season"], row["fidelity"]): row["rows"] for row in report["database_prices_by_season_fidelity"]}
    for row in report["source_prices_by_season_fidelity"]:
        lines.append(
            f"| {row['season']} | {row['fidelity']} | {row['rows']} | {db_price.get((row['season'], row['fidelity']), 0)} |"
        )
    lines += ["", "## Trades by season", "", "| Season | Source rows | Database rows |", "| --- | ---: | ---: |"]
    db_trades = {row["season"]: row["rows"] for row in report["database_trades_by_season"]}
    for row in report["source_trades_by_season"]:
        lines.append(f"| {row['season']} | {row['rows']} | {db_trades.get(row['season'], 0)} |")
    lines += [
        "",
        "## Timestamp ranges",
        "",
        f"- Source prices: `{report['source_price_timestamp_range']['min']}` to `{report['source_price_timestamp_range']['max']}`",
        f"- Database prices: `{report['database_price_timestamp_range']['min']}` to `{report['database_price_timestamp_range']['max']}`",
        f"- Source trades: `{report['source_trade_timestamp_range']['min']}` to `{report['source_trade_timestamp_range']['max']}`",
        f"- Database trades: `{report['database_trade_timestamp_range']['min']}` to `{report['database_trade_timestamp_range']['max']}`",
        "",
        "## Duplicates",
        "",
    ]
    for key, value in report["duplicates"].items():
        lines.append(f"- {key}: {value}")
    lines += ["", "## Null or empty identifiers", ""]
    for key, value in report["database_nulls"].items():
        lines.append(f"- database {key}: {value} (source {report['source_nulls'][key]})")
    lines += ["", "## Referential checks", ""]
    for key, value in report["referential_checks"].items():
        lines.append(f"- {key}: {value}")
    lines += ["", "## Token consistency", ""]
    lines.append("```json")
    lines.append(json.dumps(report["token_consistency"], indent=2))
    lines.append("```")
    lines += ["", "## Limitations preserved by the import", ""]
    for item in report["limitations"]:
        lines.append(f"- {item}")
    lines.append("")
    (REPORT_DIR / "validation_report.md").write_text("\n".join(lines), encoding="utf-8")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Import the Hugging Face Polymarket NBA dataset into TradeLab PostgreSQL.")
    sub = parser.add_subparsers(dest="command", required=True)

    download = sub.add_parser("download", help="Download the pinned dataset revision.")
    download.add_argument("--force", action="store_true", help="Redownload files even if local copies exist.")

    sub.add_parser(
        "migrate",
        help=(
            "Apply pending schema migrations. A script that would recreate "
            "raw.polymarket_nba_prices or raw.polymarket_nba_trades is refused."
        ),
    )
    sub.add_parser("status", help="Show import status and table counts.")
    sub.add_parser("validate", help="Compare source Parquet files with PostgreSQL.")
    sub.add_parser("dry-run", help="Inspect source files without writing market data.")

    importer = sub.add_parser("import", help="Run or resume the full import.")
    importer.add_argument("--dry-run", action="store_true", help="Inspect files without writing market data.")
    importer.add_argument("--resume", action="store_true", help="Resume an interrupted import. Resume is the default behavior.")
    importer.add_argument("--skip-download", action="store_true", help="Use existing local Parquet files.")
    importer.add_argument("--validate", action="store_true", help="Run validation after the import.")

    resume = sub.add_parser("resume", help="Resume an interrupted import.")
    resume.add_argument("--skip-download", action="store_true")
    resume.add_argument("--validate", action="store_true")

    all_cmd = sub.add_parser("all", help="Download, import, and validate.")
    all_cmd.add_argument("--skip-download", action="store_true")
    return parser


# These commands load or check raw.polymarket_nba_prices and raw.polymarket_nba_trades.
LEGACY_PRICE_TRADE_COMMANDS = frozenset({"import", "resume", "validate", "all"})


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.command in LEGACY_PRICE_TRADE_COMMANDS:
        print(
            f"{args.command} is a legacy PostgreSQL loader. "
            "raw.polymarket_nba_prices and raw.polymarket_nba_trades no longer exist, "
            "so this command does not query them. "
            "Historical prices and trades are in GCS. Query them with query.catalog.connect(). "
            "download, dry-run, migrate, and status do not reload those tables.",
            file=sys.stderr,
        )
        return 2
    configure_logging()
    try:
        if args.command == "download":
            download_dataset(force=args.force)
            LOG.info("Download complete for revision %s", REVISION)
        elif args.command == "migrate":
            applied = apply_migrations(include_indexes=False)
            LOG.info("Applied migrations: %s", ", ".join(applied) if applied else "none")
        elif args.command == "status":
            print_status()
        elif args.command == "dry-run":
            run_import(dry_run=True)
        else:
            parser.error("Unknown command")
        return 0
    except DroppedTableMigrationError as exc:
        print(str(exc), file=sys.stderr)
        return 2
    except Exception:
        LOG.exception("Command failed")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
