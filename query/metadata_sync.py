"""Write column meanings into the existing PostgreSQL registry, and check it against Parquet.

``raw.dataset_columns`` is the registry. ``query/semantics.py`` is the single
in-repo place where meanings are authored. :func:`sync_column_metadata` copies
them into the registered rows. It writes only ``definition``, ``unit`` (when it
is null), and the five additive metadata columns from migration 006. It does not
touch ``dataset_definitions`` (so no license fields), research approvals,
temporal rules, crosswalk rows, or any lake object.

A registered definition that is not one of the known registration placeholders
(and was not written by this sync before) is left alone.

Run from ``tradelab-ai``::

    python3 -m query.metadata_sync plan        # show counts, write nothing
    python3 -m query.metadata_sync apply       # write, one transaction
    python3 -m query.metadata_sync validate    # compare registry to Parquet footers (read-only)

``ingestion.nba.register`` deletes and reinserts ``raw.dataset_columns`` when
datasets are registered again. Run ``apply`` after any re-registration.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import Counter
from typing import Any, Sequence

from psycopg2.extras import RealDictCursor

from query.semantics import (
    DOCUMENTED,
    DOCUMENTED_BY_RULE,
    UNDOCUMENTED,
    definition_for,
)

PLACEHOLDER_DEFINITIONS = frozenset({
    "Source column preserved. Not rescaled and not retyped.",
    "Publisher column. Original values were not recoded.",
    "Derived view reads player_season_stats. Not a separate file.",
})

# Column-class limitations. Keyed by timestamp_role, then by (dataset, column).
_ROLE_LIMITATIONS = {
    "scheduled_start_time_utc": (
        "Scheduled instant, not actual tip-off. The schedule snapshot can carry a revised start "
        "(for example a weather delay) that was not known earlier. See docs/data_sources/nba_crosswalk_exceptions.md."
    ),
    "game_clock_seconds": "Game-clock reading, not UTC. Do not align to Polymarket timestamps.",
    "report_published_at_utc": "Available only after this timestamp. Absence from a report is not evidence of health.",
    "source_fetched_at_utc": "Collection time. Can be later than the event it describes.",
}
_COLUMN_LIMITATIONS = {
    ("nba_schedule", "game_date"): "US Eastern calendar date. The UTC date differs for most evening games.",
    ("nba_player_season_stats", "season"): "Season aggregates are retrospective. They are not an as-of-date snapshot.",
}


def column_card(dataset_name: str, column_name: str, sql_type: str, temporal_class: str | None, layer: str) -> dict[str, Any]:
    """Everything one registered column should say, from the single in-repo source."""

    meaning = definition_for(dataset_name, column_name, sql_type, temporal_class)
    role = meaning.get("timestamp_role")
    limitation = _COLUMN_LIMITATIONS.get((dataset_name, column_name)) or _ROLE_LIMITATIONS.get(role or "")
    return {
        "definition": meaning["definition"],
        "unit": meaning.get("unit"),
        "timestamp_role": role,
        "origin": "derived_view" if layer == "derived_view" else "source_native",
        "definition_status": meaning["definition_status"],
        "definition_source": meaning["definition_source"],
        "known_limitations": limitation,
    }


_SELECT = """
SELECT c.column_id, d.dataset_name, d.layer, c.column_name, c.sql_type, c.temporal_class,
       c.unit, c.definition, c.timestamp_role, c.origin, c.definition_status,
       c.definition_source, c.known_limitations
FROM raw.dataset_columns AS c
JOIN raw.dataset_definitions AS d ON d.dataset_definition_id = c.dataset_definition_id
ORDER BY d.dataset_name, c.column_name
"""


def plan_sync(cursor) -> dict[str, Any]:
    """Rows that would change. Reads only."""

    cursor.execute(_SELECT)
    rows = [dict(row) for row in cursor.fetchall()]
    updates: list[dict[str, Any]] = []
    skipped_custom: list[str] = []
    for row in rows:
        managed = row["definition_status"] is not None
        if row["definition"] not in PLACEHOLDER_DEFINITIONS and not managed:
            skipped_custom.append(f"{row['dataset_name']}.{row['column_name']}")
            continue
        card = column_card(row["dataset_name"], row["column_name"], row["sql_type"], row["temporal_class"], row["layer"])
        new_unit = row["unit"] if row["unit"] is not None else card["unit"]
        target = {
            "definition": card["definition"],
            "unit": new_unit,
            "timestamp_role": card["timestamp_role"],
            "origin": card["origin"],
            "definition_status": card["definition_status"],
            "definition_source": card["definition_source"],
            "known_limitations": card["known_limitations"],
        }
        if any(row[key] != value for key, value in target.items()):
            updates.append({
                "column_id": row["column_id"],
                "dataset": row["dataset_name"],
                "column": row["column_name"],
                "was_placeholder": row["definition"] in PLACEHOLDER_DEFINITIONS,
                **target,
            })
    status = Counter(item["definition_status"] for item in updates)
    return {
        "registered_columns": len(rows),
        "placeholder_before": sum(1 for row in rows if row["definition"] in PLACEHOLDER_DEFINITIONS),
        "rows_to_update": len(updates),
        "placeholders_to_replace": sum(1 for item in updates if item["was_placeholder"]),
        "skipped_custom_definition": skipped_custom,
        "status_of_updates": dict(status),
        "updates": updates,
    }


def apply_sync(connection=None) -> dict[str, Any]:
    """Apply :func:`plan_sync` in one transaction. Idempotent. Returns what was written."""

    from ingestion.db import connect

    owned = connection is None
    connection = connection or connect()
    try:
        with connection.cursor(cursor_factory=RealDictCursor) as cursor:
            plan = plan_sync(cursor)
            for item in plan["updates"]:
                cursor.execute(
                    """
                    UPDATE raw.dataset_columns
                       SET definition = %(definition)s,
                           unit = %(unit)s,
                           timestamp_role = %(timestamp_role)s,
                           origin = %(origin)s,
                           definition_status = %(definition_status)s,
                           definition_source = %(definition_source)s,
                           known_limitations = %(known_limitations)s
                     WHERE column_id = %(column_id)s
                    """,
                    item,
                )
                if cursor.rowcount != 1:
                    raise RuntimeError(f"Expected one row for column_id {item['column_id']}.")
            cursor.execute(
                """
                SELECT count(*) AS total,
                       count(*) FILTER (WHERE definition = ANY(%s)) AS placeholders,
                       count(*) FILTER (WHERE definition_status = 'documented') AS documented,
                       count(*) FILTER (WHERE definition_status = 'documented_by_rule') AS by_rule,
                       count(*) FILTER (WHERE definition_status = 'undocumented') AS undocumented,
                       count(unit) AS with_unit,
                       count(timestamp_role) AS with_role
                FROM raw.dataset_columns
                """,
                (sorted(PLACEHOLDER_DEFINITIONS),),
            )
            after = dict(cursor.fetchone())
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    finally:
        if owned:
            connection.close()
    return {
        "rows_updated": len(plan["updates"]),
        "placeholders_replaced": plan["placeholders_to_replace"],
        "after": after,
    }


def metadata_summary(cursor) -> dict[str, Any]:
    cursor.execute(
        """
        SELECT count(*) AS total,
               count(*) FILTER (WHERE definition = ANY(%s)) AS placeholders,
               count(*) FILTER (WHERE definition_status = 'documented') AS documented,
               count(*) FILTER (WHERE definition_status = 'documented_by_rule') AS documented_by_rule,
               count(*) FILTER (WHERE definition_status = 'undocumented') AS undocumented,
               count(*) FILTER (WHERE definition_status IS NULL) AS unsynced,
               count(unit) AS with_unit,
               count(timestamp_role) AS with_timestamp_role
        FROM raw.dataset_columns
        """,
        (sorted(PLACEHOLDER_DEFINITIONS),),
    )
    return dict(cursor.fetchone())


# --- validation against Parquet (read-only) -----------------------------------------

# Registered Arrow type -> parquet_schema (physical, converted_type) pairs that count as a match.
_ARROW_TO_PARQUET = {
    "string": {("BYTE_ARRAY", "UTF8"), ("BYTE_ARRAY", "NONE")},
    "large_string": {("BYTE_ARRAY", "UTF8"), ("BYTE_ARRAY", "NONE")},
    "int64": {("INT64", "INT_64"), ("INT64", "NONE")},
    "int32": {("INT32", "INT_32"), ("INT32", "NONE")},
    "int16": {("INT32", "INT_16")},
    "int8": {("INT32", "INT_8")},
    "double": {("DOUBLE", "NONE"), ("DOUBLE", "DOUBLE")},
    "float": {("FLOAT", "NONE"), ("FLOAT", "FLOAT")},
    "bool": {("BOOLEAN", "NONE"), ("BOOLEAN", "BOOLEAN")},
    "date32[day]": {("INT32", "DATE")},
}


def _normalize_arrow(type_text: str) -> str:
    return type_text.strip()


def _parquet_type_matches(registered: str, physical: str, converted: str | None) -> bool:
    registered = _normalize_arrow(registered)
    converted = (converted or "NONE").upper()
    physical = physical.upper()
    if registered in _ARROW_TO_PARQUET:
        return (physical, converted) in _ARROW_TO_PARQUET[registered]
    if registered.startswith("timestamp"):
        # converted_type may be TIMESTAMP_MICROS / TIMESTAMP_MILLIS / TIMESTAMP_NANOS,
        # or None when the logical type alone carries the unit.
        return physical == "INT64" and ("TIMESTAMP" in converted or converted == "NONE")
    if registered.startswith("decimal"):
        return "DECIMAL" in converted or physical in {"INT32", "INT64", "FIXED_LEN_BYTE_ARRAY"}
    if registered.startswith("list") or registered.startswith("large_list"):
        return True  # nested; name presence is checked separately
    return True  # unknown logical type: do not claim a mismatch we cannot establish


def _registered_columns(cursor, dataset_name: str) -> dict[str, str]:
    cursor.execute(
        """
        SELECT c.column_name, c.sql_type
        FROM raw.dataset_columns c JOIN raw.dataset_definitions d USING (dataset_definition_id)
        WHERE d.dataset_name = %s
        """,
        (dataset_name,),
    )
    return {row["column_name"]: row["sql_type"] for row in cursor.fetchall()}


def _schema_json_columns(value: Any) -> dict[str, str]:
    columns = value["columns"] if isinstance(value, dict) else value
    return {item["name"]: item["type"] for item in columns}


def validate_registered_schema(*, footer_source: str = "gcs", sample_files_per_dataset: int | None = None) -> dict[str, Any]:
    """Compare registered columns with Parquet footers. Reads footers only.

    For each physical NBA dataset: registered ``raw.dataset_columns`` versus
    ``raw.lake_datasets.schema_json`` versus the footer of every raw file
    registered in ``raw.lake_files`` (names, and types where they map to DuckDB
    types). Footer reads use DuckDB ``parquet_schema``. No row is scanned.
    Hive partition columns (``season``) are not in the file footer and are
    reported as partition columns, not as mismatches.
    """

    import duckdb

    from ingestion.db import connect
    from query import catalog

    connection = connect()
    connection.set_session(readonly=True, autocommit=True)
    report: dict[str, Any] = {"datasets": {}, "polymarket": {}, "summary": {}}
    duck = duckdb.connect(database=":memory:")
    try:
        if footer_source == "gcs":
            catalog.configure_gcs(duck)
        with connection.cursor(cursor_factory=RealDictCursor) as cursor:
            cursor.execute(
                """
                SELECT l.dataset_id, l.dataset_name, l.schema_json
                FROM raw.lake_datasets l
                WHERE l.dataset_name LIKE 'nba\\_%' OR l.dataset_name LIKE 'polymarket_nba_%'
                ORDER BY l.dataset_name
                """
            )
            lake = [dict(row) for row in cursor.fetchall()]
            for entry in lake:
                name = entry["dataset_name"]
                cursor.execute(
                    "SELECT relative_path FROM raw.lake_files WHERE dataset_id = %s ORDER BY relative_path",
                    (entry["dataset_id"],),
                )
                files = [row["relative_path"] for row in cursor.fetchall()]
                if sample_files_per_dataset:
                    files = files[:sample_files_per_dataset]
                lake_cols = _schema_json_columns(entry["schema_json"])
                result: dict[str, Any] = {"files_checked": 0, "schema_json_columns": len(lake_cols)}
                if name.startswith("nba_"):
                    registered = _registered_columns(cursor, name)
                    result["registered_columns"] = len(registered)
                    result["registered_vs_schema_json"] = _diff(registered, lake_cols)
                prefix = "gs://" if footer_source == "gcs" else ""
                per_file: dict[str, dict[str, tuple[str, str]]] = {}
                for path in files:
                    uri = path if path.startswith(prefix) else path
                    rows = duck.execute(
                        "SELECT name, type, converted_type FROM parquet_schema(?) WHERE num_children IS NULL AND name <> 'duckdb_schema'",
                        [uri],
                    ).fetchall()
                    per_file[uri] = {
                        str(r[0]): (str(r[1] or ""), str(r[2] or "NONE"))
                        for r in rows
                        if r[0] is not None
                    }
                result["files_checked"] = len(per_file)
                base_columns = lake_cols
                mismatches: list[dict[str, Any]] = []
                variants: dict[str, list[str]] = {}
                for uri, cols in per_file.items():
                    signature = json.dumps(sorted((name, phys, conv) for name, (phys, conv) in cols.items()))
                    variants.setdefault(signature, []).append(uri)
                    names_missing = sorted(set(base_columns) - set(cols))
                    names_extra = sorted(set(cols) - set(base_columns))
                    type_bad = sorted(
                        column for column, (phys, conv) in cols.items()
                        if column in base_columns and not _parquet_type_matches(base_columns[column], phys, conv)
                    )
                    # Hive partition columns are absent from footers by design.
                    partition_only = {"season", "source_season", "month"}
                    names_missing = [c for c in names_missing if c not in partition_only]
                    if names_missing or names_extra or type_bad:
                        mismatches.append({
                            "file": uri.rsplit("/", 3)[-3] + "/" + uri.rsplit("/", 2)[-2] if "/" in uri else uri,
                            "missing_in_footer": names_missing,
                            "extra_in_footer": names_extra,
                            "type_mismatch": type_bad,
                        })
                result["distinct_footer_schemas"] = len(variants)
                result["files_with_mismatch"] = len(mismatches)
                result["mismatch_samples"] = mismatches[:5]
                key = "polymarket" if name.startswith("polymarket") else "datasets"
                report[key][name] = result
    finally:
        duck.close()
        connection.close()
    datasets = report["datasets"]
    report["summary"] = {
        "nba_datasets": len(datasets),
        "polymarket_datasets": len(report["polymarket"]),
        "files_checked": sum(item["files_checked"] for item in [*datasets.values(), *report["polymarket"].values()]),
        "nba_registered_vs_schema_json_mismatches": sum(
            1 for item in datasets.values() if item.get("registered_vs_schema_json", {}).get("mismatch")
        ),
        "datasets_with_footer_mismatch": sorted(
            name for name, item in {**datasets, **report["polymarket"]}.items() if item["files_with_mismatch"]
        ),
        "datasets_with_multiple_footer_schemas": sorted(
            name for name, item in {**datasets, **report["polymarket"]}.items() if item["distinct_footer_schemas"] > 1
        ),
    }
    return report


def _diff(left: dict[str, str], right: dict[str, str]) -> dict[str, Any]:
    only_left = sorted(set(left) - set(right))
    only_right = sorted(set(right) - set(left))
    type_diff = sorted(name for name in set(left) & set(right) if left[name] != right[name])
    return {
        "only_in_registry": only_left,
        "only_in_schema_json": only_right,
        "type_differs": type_diff,
        "mismatch": bool(only_left or only_right or type_diff),
    }


def validate_semantics_against_schema() -> dict[str, Any]:
    """Polymarket column cards in ``query.semantics`` versus ``raw.lake_datasets.schema_json``."""

    from ingestion.db import connect
    from query.semantics import polymarket_columns

    connection = connect()
    connection.set_session(readonly=True, autocommit=True)
    out: dict[str, Any] = {}
    try:
        with connection.cursor(cursor_factory=RealDictCursor) as cursor:
            for logical, registry in (("polymarket.prices", "polymarket_nba_prices"), ("polymarket.trades", "polymarket_nba_trades")):
                cursor.execute("SELECT schema_json FROM raw.lake_datasets WHERE dataset_name = %s", (registry,))
                row = cursor.fetchone()
                lake = _schema_json_columns(row["schema_json"])
                cards = {c["column_name"]: c["sql_type"] for c in polymarket_columns(logical) if c.get("origin") == "source"}
                out[logical] = _diff(cards, lake)
    finally:
        connection.close()
    return out


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["plan", "apply", "validate"])
    parser.add_argument("--output", help="Write the JSON report to a NEW file. An existing file is never overwritten.")
    args = parser.parse_args(argv)
    if args.action == "plan":
        from ingestion.db import connect

        connection = connect()
        connection.set_session(readonly=True, autocommit=True)
        try:
            with connection.cursor(cursor_factory=RealDictCursor) as cursor:
                plan = plan_sync(cursor)
        finally:
            connection.close()
        plan["updates"] = plan["updates"][:20]
        result: Any = plan
    elif args.action == "apply":
        result = apply_sync()
    else:
        result = {
            "schema": validate_registered_schema(),
            "semantics_vs_lake_schema": validate_semantics_against_schema(),
        }
    text = json.dumps(result, indent=2, default=str)
    if args.output:
        from pathlib import Path

        path = Path(args.output)
        if path.exists():
            print(f"Refusing to overwrite {path}", file=sys.stderr)
            return 2
        path.write_text(text + "\n", encoding="utf-8")
    else:
        print(text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
