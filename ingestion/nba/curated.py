"""Curated Parquet: every source column kept, canonical columns added.

Source values, nulls, and identifier strings are not rewritten. Game-clock
seconds are not converted to timestamps. A failed curated file is a new path
and does not replace the raw copy.
"""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from ingestion.nba.spec import INJURY_STATUS, season_label


def _broadcast_string(value: str, rows: int) -> pa.DictionaryArray:
    return pa.DictionaryArray.from_arrays(
        np.zeros(rows, dtype=np.int32),
        pa.array([value], type=pa.string()),
    )


def _append(table: pa.Table, name: str, column: pa.Array | pa.ChunkedArray) -> pa.Table:
    if name in table.column_names:
        raise ValueError(f"Refusing to replace existing column {name}.")
    return table.append_column(name, column)


def _copy_column(table: pa.Table, source: str, target: str) -> pa.Table:
    if source not in table.column_names:
        return table
    return _append(table, target, table.column(source))


def _season_columns(table: pa.Table) -> pa.Table:
    if "season" not in table.column_names:
        return table
    season = table.column("season")
    table = _append(table, "season_end_year", season)
    unique = pc.unique(season)
    if len(unique) == 1:
        value = unique[0].as_py()
        if value is None:
            labels: pa.Array = pa.nulls(table.num_rows, type=pa.string())
        else:
            labels = _broadcast_string(season_label(int(value)), table.num_rows)
    else:
        labels = pa.array(
            [None if value is None else season_label(int(value)) for value in season.to_pylist()],
            type=pa.string(),
        )
    return _append(table, "season_label", labels)


def _injury_status(table: pa.Table) -> pa.Table:
    if "status" not in table.column_names:
        return table
    mapped = []
    for value in table.column("status").to_pylist():
        if value is None:
            mapped.append(None)
        else:
            mapped.append(INJURY_STATUS.get(value, "UNKNOWN"))
    return _append(table, "canonical_availability_status", pa.array(mapped, type=pa.string()))


def curate_table(
    table: pa.Table,
    source_dataset: str,
    source_revision: str,
    source_file: str,
) -> pa.Table:
    """Return a new table. The input table is not mutated in place."""

    rows = table.num_rows
    curated = _season_columns(table)
    if source_dataset == "schedule":
        curated = _copy_column(curated, "start_time", "scheduled_start_utc")
        curated = _copy_column(curated, "home_team_id", "designated_home_team_id")
    if source_dataset == "game_events":
        curated = _copy_column(curated, "time", "game_clock_elapsed_seconds")
    if source_dataset == "injury_report":
        curated = _copy_column(curated, "report_time", "published_at_utc")
        curated = _injury_status(curated)
    if source_dataset == "espn_injuries":
        curated = _copy_column(curated, "fetched_at", "collected_at_utc")
        curated = _copy_column(curated, "updated_at", "published_at_utc")
    curated = _append(curated, "source_revision", _broadcast_string(source_revision, rows))
    curated = _append(curated, "source_dataset", _broadcast_string(source_dataset, rows))
    curated = _append(curated, "source_file", _broadcast_string(source_file, rows))
    curated = _append(curated, "source_row_number", pa.array(np.arange(rows, dtype=np.int64)))
    return curated


def write_curated(
    raw_path: Path,
    dest: Path,
    source_dataset: str,
    source_revision: str,
    source_file: str,
) -> dict[str, int]:
    dest.parent.mkdir(parents=True, exist_ok=True)
    # ParquetFile reads this object only. read_table() walks hive directories
    # and would merge seasons whose season column encodings differ.
    table = pq.ParquetFile(raw_path).read()
    curated = curate_table(table, source_dataset, source_revision, source_file)
    if curated.num_rows != table.num_rows:
        raise RuntimeError(f"Curated row count changed for {raw_path}.")
    temporary = dest.with_suffix(".partial.parquet")
    pq.write_table(curated, temporary, compression="zstd")
    temporary.replace(dest)
    return {"rows": curated.num_rows, "raw_rows": table.num_rows}
