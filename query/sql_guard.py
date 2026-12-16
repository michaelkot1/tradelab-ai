"""Read-only gate for agent SQL.

DuckDB's ``json_serialize_sql`` parses one statement into an AST. Statements it
refuses to serialize are rejected. The walk then allows only registered
relations and denies filesystem, GCS, secret, and scan functions. This is not
a keyword filter: a column named ``created_at`` is not a ``CREATE``.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Iterable

import duckdb

from ingestion.nba.spec import DERIVED_VIEWS, catalog_datasets, dataset_name

# Scalar or table functions that can read files, attach databases, or reveal secrets.
_DENIED_FUNCTIONS = frozenset({
    "copy",
    "csv_scan",
    "current_setting",
    "delta_scan",
    "duckdb_secrets",
    "duckdb_settings",
    "getenv",
    "glob",
    "iceberg_scan",
    "json_scan",
    "mysql_query",
    "ndjson_scan",
    "parquet_file_metadata",
    "parquet_kv_metadata",
    "parquet_metadata",
    "parquet_scan",
    "parquet_schema",
    "postgres_query",
    "postgres_scan",
    "query",
    "query_table",
    "read_blob",
    "read_csv",
    "read_csv_auto",
    "read_file",
    "read_json",
    "read_json_auto",
    "read_json_objects",
    "read_json_objects_auto",
    "read_ndjson",
    "read_ndjson_objects",
    "read_parquet",
    "read_text",
    "read_xlsx",
    "sniff_csv",
    "sqlite_scan",
    "which_secret",
})

_ALLOWED_TABLE_FUNCTIONS = frozenset({"generate_series", "range", "unnest"})

_ALLOWED_NODE_TYPES = frozenset({"SELECT_NODE", "SET_OPERATION_NODE"})

# Relational metadata the research connection may read. Not a second dataset registry.
_METADATA_RELATIONS = (
    ("pg", "raw", "dataset_column_mappings"),
    ("pg", "raw", "dataset_columns"),
    ("pg", "raw", "dataset_definitions"),
    ("pg", "raw", "dataset_import_files"),
    ("pg", "raw", "dataset_imports"),
    ("pg", "raw", "dataset_research_approvals"),
    ("pg", "raw", "dataset_research_status"),
    ("pg", "raw", "dataset_temporal_rules"),
    ("pg", "raw", "dataset_validation_checks"),
    ("pg", "raw", "dataset_validation_exceptions"),
    ("pg", "raw", "dataset_validation_runs"),
    ("pg", "raw", "lake_datasets"),
    ("pg", "raw", "lake_files"),
    ("pg", "raw", "nba_file_partitions"),
    ("pg", "raw", "nba_game_crosswalk"),
    ("pg", "raw", "nba_identity_map"),
    ("pg", "raw", "polymarket_nba_events"),
    ("pg", "raw", "polymarket_nba_markets"),
    ("pg", "raw", "polymarket_observation_windows"),
    ("pg", "raw", "validation_check_definitions"),
)

_POLYMARKET_VIEWS = ("prices", "trades", "events", "markets")
_CROSSWALK_VIEWS = (
    "verified_games",
    "mappings",
    "ambiguous_games",
    "unmatched_nba_games",
    "unmatched_polymarket_events",
)


@dataclass
class GuardDecision:
    """Result of parsing one agent statement. ``reason`` is empty when allowed."""

    allowed: bool
    reason: str = ""
    relations: list[tuple[str, str, str]] = field(default_factory=list)
    statement_type: str = ""


def research_relations() -> set[tuple[str, str, str]]:
    """Relations a guarded query may reference.

    Names follow the views ``ResearchCatalog`` creates. Physical Parquet stays
    behind those views. ``pg.raw`` entries are the existing catalog tables.
    """

    relations: set[tuple[str, str, str]] = set()

    def add(catalog: str, schema: str, table: str) -> None:
        relations.add((catalog.lower(), schema.lower(), table.lower()))

    for spec in catalog_datasets():
        source = str(spec["source_dataset"])
        base = str(spec["dataset_name"])
        add("", "nba", source)
        add("", "", base)
        add("", "main", base)
        if spec["layer"] == "derived_view":
            continue
        raw = f"raw_{base}"
        add("", "nba", f"raw_{source}")
        add("", "", raw)
        add("", "main", raw)
    for derived in DERIVED_VIEWS:
        add("", "nba", derived)
        add("", "", dataset_name(derived))
        add("", "main", dataset_name(derived))
    for name in _POLYMARKET_VIEWS:
        add("", "polymarket", name)
        add("", "", name)
        add("", "main", name)
    for name in _CROSSWALK_VIEWS:
        add("", "crosswalk", name)
    add("", "", "catalog_storage")
    add("", "main", "catalog_storage")
    for catalog, schema, table in _METADATA_RELATIONS:
        add(catalog, schema, table)
    return relations


def check_sql(sql: str, allow: Iterable[tuple[str, str, str]] | None = None) -> GuardDecision:
    """Parse ``sql`` and decide whether the research interface may run it.

    The parser connection has no secrets and no attached data. A failure of
    ``json_serialize_sql`` rejects the statement, which is how INSERT, COPY,
    ATTACH, and multi-statement scripts are stopped.
    """

    text = (sql or "").strip()
    if text.endswith(";"):
        text = text[:-1].rstrip()
    if not text or "\x00" in text:
        return GuardDecision(False, "The research interface only runs a single SELECT statement.")

    allowed = {(item[0].lower(), item[1].lower(), item[2].lower()) for item in (allow or research_relations())}
    try:
        connection = duckdb.connect(database=":memory:")
    except duckdb.Error as exc:
        return GuardDecision(False, f"Could not open a parser connection: {exc}")
    try:
        row = connection.execute("SELECT json_serialize_sql(?)", [text]).fetchone()
    except duckdb.Error as exc:
        return GuardDecision(False, _parser_rejection(str(exc)))
    finally:
        connection.close()
    if row is None or row[0] is None:
        return GuardDecision(False, "The statement could not be parsed.")
    try:
        import json

        payload = json.loads(row[0])
    except json.JSONDecodeError:
        return GuardDecision(False, "The statement could not be parsed.")
    if payload.get("error"):
        return GuardDecision(False, _parser_rejection(str(payload.get("error_message") or "statement rejected")))
    statements = payload.get("statements") or []
    if len(statements) != 1:
        return GuardDecision(False, "The research interface only runs a single SELECT statement.")
    node = statements[0].get("node") or {}
    statement_type = str(node.get("type") or "")
    if statement_type not in _ALLOWED_NODE_TYPES:
        return GuardDecision(
            False,
            "Only analytical SELECT queries are allowed.",
            statement_type=statement_type,
        )

    ctes = _collect_ctes(node)
    relations: list[tuple[str, str, str]] = []
    problems: list[str] = []
    _walk(node, allowed, ctes, relations, problems)
    if problems:
        return GuardDecision(False, problems[0], relations=relations, statement_type=statement_type)
    return GuardDecision(True, relations=relations, statement_type=statement_type)


def _parser_rejection(message: str) -> str:
    lowered = message.lower()
    if "only select" in lowered or "not implemented" in lowered:
        return (
            "Only a single analytical SELECT is allowed. "
            "INSERT, UPDATE, DELETE, DROP, CREATE, ALTER, COPY, ATTACH, DETACH, "
            "INSTALL, and other administrative statements are rejected."
        )
    return "The statement was rejected by the SQL parser."


def _collect_ctes(node: Any) -> set[str]:
    found: set[str] = set()

    def visit(value: Any) -> None:
        if isinstance(value, dict):
            cte_map = value.get("cte_map")
            if isinstance(cte_map, dict):
                for item in cte_map.get("map") or []:
                    if isinstance(item, dict) and item.get("key"):
                        found.add(str(item["key"]).lower())
            for child in value.values():
                visit(child)
        elif isinstance(value, list):
            for child in value:
                visit(child)

    visit(node)
    return found


def _walk(
    node: Any,
    allow: set[tuple[str, str, str]],
    ctes: set[str],
    relations: list[tuple[str, str, str]],
    problems: list[str],
) -> None:
    if problems:
        return
    if isinstance(node, list):
        for child in node:
            _walk(child, allow, ctes, relations, problems)
        return
    if not isinstance(node, dict):
        return

    function_name = node.get("function_name")
    if isinstance(function_name, str) and function_name:
        _check_function(function_name, str(node.get("type") or ""), problems)
        if problems:
            return

    if node.get("type") == "BASE_TABLE":
        relation = (
            str(node.get("catalog_name") or "").lower(),
            str(node.get("schema_name") or "").lower(),
            str(node.get("table_name") or "").lower(),
        )
        _check_relation(relation, allow, ctes, relations, problems)
        if problems:
            return

    for child in node.values():
        _walk(child, allow, ctes, relations, problems)


def _check_function(name: str, node_type: str, problems: list[str]) -> None:
    lowered = name.lower()
    if node_type == "TABLE_FUNCTION" and lowered not in _ALLOWED_TABLE_FUNCTIONS:
        problems.append(f"Table function {name} is not available in research queries.")
        return
    if lowered in _DENIED_FUNCTIONS or lowered.startswith("read_") or lowered.endswith("_scan"):
        problems.append(f"Function {name} is not available in research queries.")
        return
    if "secret" in lowered:
        problems.append(f"Function {name} is not available in research queries.")


def _check_relation(
    relation: tuple[str, str, str],
    allow: set[tuple[str, str, str]],
    ctes: set[str],
    relations: list[tuple[str, str, str]],
    problems: list[str],
) -> None:
    catalog, schema, table = relation
    if not table:
        problems.append("A table reference could not be identified.")
        return
    if _looks_like_path(table):
        problems.append("Filesystem and object-storage paths are not readable from research queries.")
        return
    if schema == "" and table in ctes:
        return
    if relation not in allow:
        label = ".".join(part for part in relation if part) or table
        problems.append(f"Relation {label} is not a registered research view.")
        return
    if relation not in relations:
        relations.append(relation)


def _looks_like_path(table: str) -> bool:
    lowered = table.lower()
    if "://" in lowered or lowered.startswith("/") or lowered.startswith("~"):
        return True
    suffixes = (".parquet", ".csv", ".json", ".ndjson", ".txt", ".duckdb", ".db")
    return lowered.endswith(suffixes)
