"""Unified research catalog for NBA and Polymarket data.

Agents discover datasets here instead of opening GCS paths or attaching
PostgreSQL themselves. Metadata is read from the existing ``raw`` catalog.
Parquet stays in the lake. This module does not create a second registry,
does not copy fact tables into PostgreSQL, and does not approve pregame or
live research.
"""

from __future__ import annotations

import hashlib
import json
import re
import threading
import time
import uuid
from dataclasses import asdict, dataclass, field
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Mapping, Sequence

import duckdb
from psycopg2.extras import RealDictCursor

from ingestion.db import connect as connect_postgres
from ingestion.nba.spec import CROSSWALK_AUDIT_ID, by_source_dataset, season_label
from query import catalog
from query.semantics import (
    RETROSPECTIVE_ELIGIBILITY,
    concept_matches,
    curated_additions,
    definition_for,
    logical_name,
    polymarket_columns,
    relationship_note,
    resolve_name,
    timestamp_inventory,
)
from query.sql_guard import check_sql, research_relations
from query.temporal import (
    assess_request,
    authorize_research,
    label_rule,
    parse_prediction_time,
    require_global_mode_approval,
)

HARD_MAX_ROWS = 100_000
_SECRET_RE = re.compile(
    r"(password|bearer_token|bearer)\s*[=:]\s*\S+|ya29\.[0-9A-Za-z\-_]+",
    re.IGNORECASE,
)
_POLYMARKET_LAKE = {
    "polymarket_nba_prices": "polymarket.prices",
    "polymarket_nba_trades": "polymarket.trades",
}
_STATUS_SQL = {
    "verified": "high_confidence",
    "ambiguous": "rejected_ambiguous",
    "unmatched_nba": "unmatched_nba",
    "unmatched_polymarket": "unmatched_polymarket",
    "unresolved": "candidate_unresolved",
}


class ResearchQueryError(Exception):
    """A research query was rejected or failed. The message does not contain secrets."""

    def __init__(self, message: str, assessment: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.assessment = assessment


class ResearchModeError(ResearchQueryError):
    """Pregame or live research was requested and is not approved."""


@dataclass
class DatasetSummary:
    """One discoverable dataset. Aliases are omitted unless requested."""

    name: str
    registry_name: str
    description: str
    provider: str
    category: str
    grain: str
    kind: str
    source_revision: str | None
    curated_revision: str | None
    seasons: list[str]
    season_end_years: list[int]
    date_coverage: dict[str, str | None]
    row_count: int | None
    storage_location: str
    validation_status: str
    data_quality_status: str
    available: bool
    validated: bool
    historically_research_approved: bool
    pregame_research_approved: bool
    live_research_approved: bool
    retrospective_only: bool
    additional_temporal_restrictions: list[str]
    temporal_eligibility: str
    query_view: str
    approval_scope: str
    physical_dataset: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class DatasetDescription:
    """Schema, clocks, and limitations for one dataset."""

    name: str
    summary: DatasetSummary
    columns: list[dict[str, Any]]
    primary_key: list[str]
    foreign_key_notes: list[str]
    column_mappings: list[dict[str, Any]]
    temporal_rules: list[dict[str, Any]]
    limitations: list[str]
    known_missing: list[dict[str, str]]
    required_filters: list[str]
    example_queries: list[str]
    timestamp_inventory: dict[str, str]

    def to_dict(self) -> dict[str, Any]:
        payload = asdict(self)
        payload["summary"] = self.summary.to_dict()
        return payload


@dataclass
class ColumnMatch:
    dataset: str
    column_name: str
    sql_type: str
    temporal_class: str | None
    definition: str
    explanation: str
    score: int

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class GameMappings:
    status: str
    audit_id: str
    row_count: int
    returned_rows: int
    truncated: bool
    one_to_one: bool
    ambiguous_excluded: bool
    scheduled_start_is_actual_tipoff: bool
    cohort_counts: dict[str, dict[str, int]]
    rows: list[dict[str, Any]]
    notes: list[str]
    checked: list[dict[str, Any]] = field(default_factory=list)
    # Separate labels. They are derived from existing columns and never fold into one score.
    identity_confidence: str | None = None
    scheduled_time_agreement: str | None = None
    actual_tip_off_available: bool = False

    def to_dict(self) -> dict[str, Any]:
        return _jsonable(asdict(self))


@dataclass
class ResearchProvenance:
    """In-memory record a caller can persist. Row payloads are not included."""

    transformation_id: str
    query_hash: str
    dataset_names: list[str]
    source_revisions: dict[str, str | None]
    curated_revisions: dict[str, str | None]
    crosswalk_revision: str | None
    prediction_time: str | None
    validation_status: dict[str, str]
    execution_seconds: float
    row_count: int
    truncated: bool
    warnings: list[str]
    exceptions: list[str]
    parameter_count: int

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class QueryResult:
    columns: list[dict[str, str]]
    rows: list[dict[str, Any]]
    row_count: int
    truncated: bool
    execution_seconds: float
    revisions: dict[str, str | None]
    temporal_warnings: list[str]
    data_quality_warnings: list[str]
    provenance: ResearchProvenance

    def to_dict(self) -> dict[str, Any]:
        payload = asdict(self)
        payload["rows"] = _jsonable(self.rows)
        payload["provenance"] = self.provenance.to_dict()
        return payload

    def save_provenance(self, path: str | Path) -> Path:
        """Write the provenance record to a local JSON file. Rows are not written."""

        destination = Path(path).expanduser()
        if destination.suffix.lower() == ".parquet":
            raise ResearchQueryError("Provenance is JSON metadata. Refusing to write a Parquet result file.")
        text = str(destination)
        if text.startswith("gs://") or text.startswith("s3://"):
            raise ResearchQueryError("Provenance is not written to object storage.")
        resolved = destination.resolve()
        lake = catalog.lake_storage_root().resolve()
        if resolved == lake or lake in resolved.parents:
            raise ResearchQueryError("Provenance is not written into the local lake backup.")
        resolved.parent.mkdir(parents=True, exist_ok=True)
        resolved.write_text(json.dumps(self.provenance.to_dict(), indent=2), encoding="utf-8")
        return resolved


def attach_logical_views(con: duckdb.DuckDBPyConnection, audit_id: str = CROSSWALK_AUDIT_ID) -> None:
    """Add schema-qualified names on a connection that already has catalog views.

    The new views select the existing views. They do not copy Parquet.
    """

    present = {
        str(row[0])
        for row in con.execute(
            """
            SELECT table_name
            FROM information_schema.tables
            WHERE table_schema = 'main' AND table_type IN ('VIEW', 'BASE TABLE')
            """
        ).fetchall()
    }
    con.execute("CREATE SCHEMA IF NOT EXISTS nba")
    con.execute("CREATE SCHEMA IF NOT EXISTS polymarket")
    for spec in by_source_dataset().values():
        source = str(spec["source_dataset"])
        base = str(spec["dataset_name"])
        if base in present:
            con.execute(f"CREATE OR REPLACE VIEW nba.{source} AS SELECT * FROM main.{base}")
        raw_name = f"raw_{base}"
        if raw_name in present and spec["layer"] != "derived_view":
            con.execute(f"CREATE OR REPLACE VIEW nba.raw_{source} AS SELECT * FROM main.{raw_name}")
    for name in ("prices", "trades", "events", "markets"):
        if name in present:
            con.execute(f"CREATE OR REPLACE VIEW polymarket.{name} AS SELECT * FROM main.{name}")
    try:
        con.execute("SELECT 1 FROM pg.raw.nba_game_crosswalk LIMIT 0")
    except duckdb.Error:
        return
    quoted = catalog.sql_quote(audit_id)
    con.execute("CREATE SCHEMA IF NOT EXISTS crosswalk")
    con.execute(
        f"""
        CREATE OR REPLACE VIEW crosswalk.mappings AS
        SELECT * FROM pg.raw.nba_game_crosswalk
        WHERE audit_id = {quoted}
        """
    )
    con.execute(
        """
        CREATE OR REPLACE VIEW crosswalk.verified_games AS
        SELECT * FROM crosswalk.mappings
        WHERE match_status = 'high_confidence'
        """
    )
    con.execute(
        """
        CREATE OR REPLACE VIEW crosswalk.ambiguous_games AS
        SELECT * FROM crosswalk.mappings
        WHERE match_status = 'rejected_ambiguous'
        """
    )
    con.execute(
        """
        CREATE OR REPLACE VIEW crosswalk.unmatched_nba_games AS
        SELECT * FROM crosswalk.mappings
        WHERE match_status = 'unmatched_nba'
        """
    )
    con.execute(
        """
        CREATE OR REPLACE VIEW crosswalk.unmatched_polymarket_events AS
        SELECT * FROM crosswalk.mappings
        WHERE match_status = 'unmatched_polymarket'
        """
    )


class ResearchCatalog:
    """Discover, describe, and query the TradeLab lake.

    Each :meth:`query` opens its own in-memory DuckDB database. GCS is the
    default backend. ``storage='gcs'`` does not fall back to local files.
    ``storage='local'`` is used only when the caller asks for it.
    """

    def __init__(
        self,
        *,
        storage: str | None = None,
        polymarket_revision: str | None = None,
        nba_source_revision: str | None = None,
        nba_curated_revision: str | None = None,
        max_rows: int = 10_000,
        timeout_seconds: float = 120.0,
        crosswalk_audit_id: str = CROSSWALK_AUDIT_ID,
    ) -> None:
        if max_rows < 1 or max_rows > HARD_MAX_ROWS:
            raise ValueError(f"max_rows must be between 1 and {HARD_MAX_ROWS}.")
        if timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be positive.")
        self.storage = storage
        self.polymarket_revision = polymarket_revision
        self.nba_source_revision = nba_source_revision
        self.nba_curated_revision = nba_curated_revision
        self.max_rows = max_rows
        self.timeout_seconds = timeout_seconds
        self.crosswalk_audit_id = crosswalk_audit_id

    def list_datasets(
        self,
        *,
        provider: str | None = None,
        category: str | None = None,
        season: str | int | None = None,
        validation_status: str | None = None,
        kind: str | None = None,
        include_aliases: bool = False,
    ) -> list[DatasetSummary]:
        """List datasets. Derived views and aliases are not counted as physical files."""

        records = self._snapshot()["datasets"]
        rows = [record for record in records if include_aliases or record.kind != "alias"]
        if provider:
            needle = provider.casefold()
            rows = [row for row in rows if needle in row.provider.casefold()]
        if category:
            rows = [row for row in rows if row.category == category]
        if season is not None:
            rows = [row for row in rows if _season_matches(row, season)]
        if validation_status:
            wanted = validation_status.casefold()
            rows = [
                row
                for row in rows
                if row.validation_status.casefold() == wanted or row.data_quality_status.casefold() == wanted
            ]
        if kind:
            rows = [row for row in rows if row.kind == kind]
        return rows

    def describe_dataset(self, name: str) -> DatasetDescription:
        """Column meanings, keys, clocks, and the filters a query should use."""

        snapshot = self._snapshot()
        summary = _require(snapshot, name)
        logical = summary.name
        base_name = summary.physical_dataset if summary.kind == "alias" and summary.physical_dataset else logical
        source_name = snapshot["datasets_by_name"][base_name].registry_name
        columns = [_enrich_column(source_name, column) for column in snapshot["columns"].get(base_name, [])]
        if summary.kind == "physical" and logical.startswith("nba."):
            source_dataset = logical.split(".", 1)[1]
            present = {column["column_name"] for column in columns}
            columns.extend(curated_additions(source_dataset, present))
        elif summary.kind == "alias" and logical.startswith("nba.raw_"):
            columns.append({
                "column_name": "source_revision",
                "sql_type": "string",
                "nullable": False,
                "temporal_class": None,
                "definition": "Source revision added by the raw view. Curated copies are not on this view.",
                "unit": None,
                "timestamp_role": None,
                "origin": "view",
                "is_primary_key": False,
                "registered_definition": None,
                "copied_from": None,
            })
        elif logical in {"polymarket.prices", "polymarket.trades"} and not columns:
            columns = polymarket_columns(logical)
        elif logical in {"polymarket.events", "polymarket.markets", "crosswalk.game_mappings"}:
            columns = snapshot["columns"].get(logical, columns)
        limitations = list(summary.additional_temporal_restrictions)
        limitations.extend(snapshot["notes"].get(base_name, []))
        known_missing = snapshot["exceptions"].get(base_name, [])
        names = {column["column_name"] for column in columns}
        return DatasetDescription(
            name=logical,
            summary=summary,
            columns=columns,
            primary_key=list(snapshot["primary_keys"].get(base_name, [])),
            foreign_key_notes=[note for note in (relationship_note(column) for column in names) if note],
            column_mappings=snapshot["mappings"].get(base_name, []),
            temporal_rules=[label_rule(rule) for rule in snapshot["rules"].get(base_name, [])],
            limitations=_unique(limitations),
            known_missing=known_missing,
            required_filters=_required_filters(summary),
            example_queries=_example_sql(summary),
            timestamp_inventory=timestamp_inventory(names, logical if not logical.startswith("nba.raw_") else "nba." + logical[len("nba.raw_"):]),
        )

    def search_columns(self, concept: str, *, limit: int = 40) -> list[ColumnMatch]:
        """Find fields by meaning. Column names alone do not decide the match."""

        if not concept or not concept.strip():
            raise ValueError("concept must be a non-empty search phrase.")
        snapshot = self._snapshot()
        concepts = concept_matches(concept)
        concept_datasets = {dataset for concept in concepts for dataset in concept["datasets"]}
        concept_columns = {column for concept in concepts for column in concept["columns"]}
        explanations = {concept["id"]: concept["summary"] for concept in concepts}
        lowered = concept.casefold()
        tokens = [token for token in re.split(r"[^a-z0-9_]+", lowered) if len(token) > 2]
        matches: list[ColumnMatch] = []
        for logical, columns in snapshot["columns"].items():
            summary = snapshot["datasets_by_name"].get(logical)
            if summary is None or summary.kind == "alias":
                continue
            for column in columns:
                enriched = _enrich_column(summary.registry_name, column)
                name = enriched["column_name"]
                definition = str(enriched.get("definition") or "")
                score = 0
                why: list[str] = []
                named_by_concept = bool(concepts and logical in concept_datasets and name in concept_columns)
                if named_by_concept:
                    score += 80
                    why.extend(explanations.values())
                elif concepts and logical in concept_datasets and any(
                    term in f"{name} {definition}".casefold()
                    for concept in concepts
                    for term in concept["terms"]
                ):
                    score += 25
                    why.extend(explanations.values())
                if name.casefold() in lowered or name.casefold() in tokens:
                    score += 30
                for token in tokens:
                    if token == name.casefold() or token in name.casefold().split("_"):
                        score += 15
                    elif token in definition.casefold():
                        score += 8
                if score < 30:
                    continue
                if concepts and not named_by_concept and logical not in concept_datasets:
                    continue
                explanation = " ".join(_unique(why)) or definition
                if summary.kind == "derived_view":
                    explanation += " Counting stats on this derived view are rescaled; rates, gp, and poss are not."
                matches.append(ColumnMatch(
                    dataset=logical,
                    column_name=name,
                    sql_type=str(enriched.get("sql_type") or ""),
                    temporal_class=enriched.get("temporal_class"),
                    definition=definition,
                    explanation=explanation,
                    score=score,
                ))
        matches.sort(key=lambda item: (-item.score, item.dataset, item.column_name))
        return matches[:limit]

    def get_temporal_rules(self, name: str) -> dict[str, Any]:
        """Registered uses and the clocks an agent must not invent."""

        description = self.describe_dataset(name)
        return {
            "dataset": description.name,
            "temporal_eligibility": description.summary.temporal_eligibility,
            "historically_research_approved": description.summary.historically_research_approved,
            "pregame_research_approved": False,
            "live_research_approved": False,
            "authorization": {
                mode: authorize_research(mode, {
                    "historically_research_approved": description.summary.historically_research_approved,
                    "pregame_research_approved": description.summary.pregame_research_approved,
                    "live_research_approved": description.summary.live_research_approved,
                })
                for mode in ("historical", "pregame", "live")
            },
            "rule_semantics": "predicate",
            "rule_note": (
                "Each rule is a temporal predicate. temporal_predicate_satisfiable (stored as allowed) says whether "
                "the predicate can be satisfied for that use. It does not authorize research. Authorization needs "
                "the global mode approval and the dataset approval for the mode."
            ),
            "retrospective_only": description.summary.retrospective_only,
            "rules": [label_rule(rule) for rule in description.temporal_rules],
            "timestamp_inventory": description.timestamp_inventory,
            "limitations": description.limitations,
            "known_missing": description.known_missing,
        }

    def validate_temporal_eligibility(
        self,
        datasets: Sequence[str],
        prediction_time: str | datetime,
        research_mode: str = "historical",
    ) -> dict[str, Any]:
        """Explain whether these datasets may be used at ``prediction_time``.

        Pregame and live modes return errors. Historical mode returns warnings
        when a predicate still has to be applied. No fact rows are deleted.
        """

        if not datasets:
            raise ValueError("datasets must name at least one dataset.")
        instant = parse_prediction_time(prediction_time)
        snapshot = self._snapshot()
        records = []
        for name in datasets:
            summary = _require(snapshot, name)
            logical = summary.name if summary.kind != "alias" else (summary.physical_dataset or summary.name)
            physical = snapshot["datasets_by_name"][logical]
            records.append({
                "name": physical.name,
                "kind": physical.kind,
                "temporal_eligibility": physical.temporal_eligibility,
                "historically_research_approved": physical.historically_research_approved,
                "pregame_research_approved": physical.pregame_research_approved,
                "live_research_approved": physical.live_research_approved,
                "validation_status": physical.validation_status,
                "rules": snapshot["rules"].get(physical.name, []),
                "columns": snapshot["columns"].get(physical.name, []),
            })
        result = assess_request(records, prediction_time=instant, research_mode=research_mode)
        result["rows_removed"] = 0
        return result

    def get_game_mappings(
        self,
        status: str = "verified",
        *,
        nba_game_id: str | None = None,
        polymarket_event_id: str | None = None,
        team_id: str | None = None,
        game_date: str | date | None = None,
        season_label_value: str | None = None,
        limit: int = 5000,
    ) -> GameMappings:
        """Read the existing crosswalk. Verified rows are the default.

        Ambiguous events stay out until ``status='ambiguous'``. Team filters use
        franchise ids, not names. Scheduled-start equality is not tip-off.
        """

        if limit < 1 or limit > HARD_MAX_ROWS:
            raise ValueError(f"limit must be between 1 and {HARD_MAX_ROWS}.")
        requested = status.strip().lower()
        if requested == "no_price_observations":
            return self._games_without_prices(
                nba_game_id=nba_game_id,
                team_id=team_id,
                game_date=game_date,
                limit=limit,
            )
        if requested not in _STATUS_SQL and requested != "all":
            raise ValueError(
                "status must be verified, ambiguous, unmatched_nba, unmatched_polymarket, "
                "unresolved, all, or no_price_observations."
            )
        clauses = ["audit_id = %s"]
        params: list[Any] = [self.crosswalk_audit_id]
        if requested != "all":
            clauses.append("match_status = %s")
            params.append(_STATUS_SQL[requested])
        if nba_game_id:
            clauses.append("nba_game_id = %s")
            params.append(nba_game_id)
        if polymarket_event_id:
            clauses.append("polymarket_event_id = %s")
            params.append(polymarket_event_id)
        if team_id:
            clauses.append("(nba_home_team_id = %s OR nba_away_team_id = %s)")
            params.extend([team_id, team_id])
        if game_date is not None:
            clauses.append("nba_game_date = %s")
            params.append(game_date)
        if season_label_value:
            clauses.append("polymarket_season_label = %s")
            params.append(season_label_value)
        where = " AND ".join(clauses)
        connection = _readonly_postgres()
        try:
            with connection.cursor(cursor_factory=RealDictCursor) as cursor:
                cohort = _cohort_counts(cursor, self.crosswalk_audit_id)
                cursor.execute(f"SELECT count(*) AS n FROM raw.nba_game_crosswalk WHERE {where}", params)
                total = int(cursor.fetchone()["n"])
                cursor.execute(
                    f"""
                    SELECT audit_id, polymarket_event_id, polymarket_slug, polymarket_season_label,
                           polymarket_game_start_time_text, polymarket_game_start_time_utc,
                           nba_game_id, nba_season_end_year, nba_game_date, nba_scheduled_start_utc,
                           nba_home_team_id, nba_away_team_id, nba_game_type, match_method,
                           start_time_delta_seconds, start_time_equal, inside_price_window,
                           match_status, validation_result, notes
                    FROM raw.nba_game_crosswalk
                    WHERE {where}
                    ORDER BY nba_game_date NULLS LAST, nba_game_id NULLS LAST, polymarket_event_id NULLS LAST
                    LIMIT %s
                    """,
                    [*params, limit + 1],
                )
                fetched = [_jsonable(dict(row)) for row in cursor.fetchall()]
        finally:
            connection.close()
        truncated = len(fetched) > limit
        rows = fetched[:limit]
        for row in rows:
            row["identity_confidence"] = _identity_confidence(row.get("match_status"))
            row["scheduled_time_agreement"] = _scheduled_time_agreement(
                row.get("start_time_equal"), row.get("start_time_delta_seconds")
            )
            row["actual_tip_off_available"] = False
        verified = cohort.get("high_confidence", {})
        one_to_one = (
            verified.get("rows", 0) == verified.get("events", 0) == verified.get("games", 0) and verified.get("rows", 0) > 0
        )
        notes = [
            "start_time_equal compares scheduled timestamps. It is not actual tip-off. actual_start_time_utc is not a column.",
            "High-confidence rows are the verified cohort. rejected_ambiguous rows are excluded unless status='ambiguous'.",
            "Unmatched NBA games and unmatched Polymarket events stay in the table under their own statuses.",
            "Team filters compare franchise ids. Similar team names are not a match.",
            "identity_confidence, scheduled_time_agreement, and actual_tip_off_available are separate labels. They are not one score.",
        ]
        if not one_to_one:
            notes.append("The high-confidence cohort is not one-to-one in the current table. Do not treat it as verified.")
        return GameMappings(
            status=requested,
            audit_id=self.crosswalk_audit_id,
            row_count=total,
            returned_rows=len(rows),
            truncated=truncated,
            one_to_one=one_to_one if requested in {"verified", "all"} else True,
            ambiguous_excluded=requested != "ambiguous" and requested != "all",
            scheduled_start_is_actual_tipoff=False,
            cohort_counts=cohort,
            rows=rows,
            notes=notes,
            identity_confidence="high" if requested == "verified" and one_to_one else (
                "mixed" if requested == "all" else _identity_confidence(_STATUS_SQL.get(requested, requested))
            ),
            scheduled_time_agreement=(
                "equal" if requested == "verified" and one_to_one else "see_row"
            ),
            actual_tip_off_available=False,
        )

    def validate_crosswalk(self) -> dict[str, Any]:
        """Read-only validation of the verified crosswalk cohort. Edits nothing.

        Keeps identity confidence, scheduled-time agreement, and the absent
        actual tip-off separate. See :mod:`query.validation`.
        """

        from query.validation import validate_crosswalk

        return validate_crosswalk(self.crosswalk_audit_id)

    def session(self, **kwargs: Any):
        """Open a reusable :class:`query.session.ResearchSession` with this catalog's defaults."""

        from query.session import ResearchSession

        return ResearchSession(
            storage=kwargs.get("storage", self.storage),
            polymarket_revision=kwargs.get("polymarket_revision", self.polymarket_revision),
            nba_source_revision=kwargs.get("nba_source_revision", self.nba_source_revision),
            nba_curated_revision=kwargs.get("nba_curated_revision", self.nba_curated_revision),
            max_rows=kwargs.get("max_rows", self.max_rows),
            timeout_seconds=kwargs.get("timeout_seconds", self.timeout_seconds),
            crosswalk_audit_id=kwargs.get("crosswalk_audit_id", self.crosswalk_audit_id),
            agent_id=kwargs.get("agent_id"),
            snapshot=kwargs.get("snapshot"),
            experiment_id=kwargs.get("experiment_id"),
            record_provenance=bool(kwargs.get("record_provenance", False)),
        )

    def query(
        self,
        sql: str,
        parameters: Sequence[Any] | None = None,
        *,
        research_mode: str | None = None,
        prediction_time: str | datetime | None = None,
        max_rows: int | None = None,
        timeout_seconds: float | None = None,
    ) -> QueryResult:
        """Run one analytical SELECT. Writes, paths, and secrets are rejected.

        Parameters are bound and are not stored on the provenance record.
        The statement is not rewritten to drop rows that fail a temporal predicate.
        Each call opens a short-lived :class:`query.session.ResearchSession` so
        semantics stay unchanged. Prefer :meth:`session` for repeated queries.
        """

        with self.session() as session:
            return session.query(
                sql,
                parameters,
                research_mode=research_mode,
                prediction_time=prediction_time,
                max_rows=max_rows,
                timeout_seconds=timeout_seconds,
            )

    def _open(self) -> duckdb.DuckDBPyConnection:
        connection = catalog.connect(
            revision=self.polymarket_revision,
            attach_postgres=True,
            require_complete=True,
            storage=self.storage,
        )
        try:
            try:
                connection.execute("SET enable_progress_bar = false")
            except duckdb.Error:
                pass
            catalog.attach_nba_views(
                connection,
                source_revision=self.nba_source_revision,
                curated_revision=self.nba_curated_revision,
            )
            attach_logical_views(connection, self.crosswalk_audit_id)
        except Exception:
            connection.close()
            raise
        return connection

    def _snapshot(self) -> dict[str, Any]:
        connection = _readonly_postgres()
        try:
            return _load_snapshot(connection, self.crosswalk_audit_id)
        finally:
            connection.close()

    def _games_without_prices(
        self,
        *,
        nba_game_id: str | None,
        team_id: str | None,
        game_date: str | date | None,
        limit: int,
    ) -> GameMappings:
        if not nba_game_id and game_date is None:
            raise ResearchQueryError(
                "no_price_observations requires nba_game_id or game_date so only that game's "
                "season and neighboring months are read."
            )
        verified = self.get_game_mappings(
            "verified",
            nba_game_id=nba_game_id,
            team_id=team_id,
            game_date=game_date,
            limit=limit,
        )
        if not verified.rows:
            verified.notes.append("No verified mapping matched the filter, so prices were not read.")
            return verified
        event_ids = [row["polymarket_event_id"] for row in verified.rows if row.get("polymarket_event_id")]
        connection = _readonly_postgres()
        try:
            with connection.cursor(cursor_factory=RealDictCursor) as cursor:
                cursor.execute(
                    """
                    SELECT event_id, condition_id, market_type, question
                    FROM raw.polymarket_nba_markets
                    WHERE event_id = ANY(%s)
                    """,
                    (event_ids,),
                )
                markets = [dict(row) for row in cursor.fetchall()]
        finally:
            connection.close()
        by_event: dict[str, list[dict[str, Any]]] = {}
        for market in markets:
            by_event.setdefault(str(market["event_id"]), []).append(market)
        checked: list[dict[str, Any]] = []
        missing: list[dict[str, Any]] = []
        duck = None
        try:
            duck = self._open()
            for game in verified.rows:
                event_id = str(game.get("polymarket_event_id") or "")
                linked = by_event.get(event_id, [])
                condition_ids = [str(item["condition_id"]) for item in linked if item.get("condition_id")]
                season = game.get("polymarket_season_label")
                played = game.get("nba_game_date")
                months = _neighbor_months(played) if played else []
                priced: set[str] = set()
                if condition_ids and season and months:
                    placeholders = ", ".join(["?"] * len(condition_ids))
                    month_holders = ", ".join(["?"] * len(months))
                    found, _, _ = _execute(
                        duck,
                        f"""
                        SELECT DISTINCT condition_id
                        FROM polymarket.prices
                        WHERE source_season = ?
                          AND observation_month IN ({month_holders})
                          AND condition_id IN ({placeholders})
                        """,
                        [season, *months, *condition_ids],
                        self.timeout_seconds,
                    )
                    priced = {str(row[0]) for row in found}
                entry = {
                    "nba_game_id": game.get("nba_game_id"),
                    "polymarket_event_id": event_id,
                    "market_count": len(linked),
                    "priced_market_count": len(priced),
                    "partitions": {"source_season": season, "observation_months": months},
                }
                checked.append(entry)
                if linked and not priced:
                    missing.append({**game, **entry})
        except Exception as exc:
            raise ResearchQueryError(scrub(str(exc))) from None
        finally:
            if duck is not None:
                duck.close()
        notes = list(verified.notes)
        notes.append(
            "Price absence is judged only on the game's season partition and the neighboring UTC months. "
            "Other months were not scanned. Missing observations inside a month are not interpolated."
        )
        return GameMappings(
            status="no_price_observations",
            audit_id=verified.audit_id,
            row_count=len(missing),
            returned_rows=len(missing),
            truncated=False,
            one_to_one=verified.one_to_one,
            ambiguous_excluded=True,
            scheduled_start_is_actual_tipoff=False,
            cohort_counts=verified.cohort_counts,
            rows=missing,
            notes=notes,
            checked=checked,
        )


def scrub(message: str) -> str:
    """Remove credential-shaped substrings from an error before it is returned."""

    return _SECRET_RE.sub("***", message)


def _readonly_postgres():
    connection = connect_postgres()
    connection.rollback()
    connection.set_session(readonly=True, autocommit=True)
    return connection


def _load_snapshot(connection, audit_id: str) -> dict[str, Any]:
    with connection.cursor(cursor_factory=RealDictCursor) as cursor:
        cursor.execute(_DEFINITION_SQL)
        definitions = [dict(row) for row in cursor.fetchall()]
        cursor.execute(_COLUMN_SQL)
        column_rows = [dict(row) for row in cursor.fetchall()]
        cursor.execute(_RULE_SQL)
        rule_rows = [dict(row) for row in cursor.fetchall()]
        cursor.execute(_MAPPING_SQL)
        mapping_rows = [dict(row) for row in cursor.fetchall()]
        cursor.execute(_EXCEPTION_SQL)
        exception_rows = [dict(row) for row in cursor.fetchall()]
        cursor.execute(_SEASON_SQL)
        season_rows = [dict(row) for row in cursor.fetchall()]
        cursor.execute(
            """
            SELECT dataset_name, source_name, source_revision, relative_path, row_count, status,
                   min_timestamp_utc, max_timestamp_utc, notes, schema_json
            FROM raw.lake_datasets
            WHERE dataset_name LIKE 'polymarket%'
            """
        )
        polymarket_lake = [dict(row) for row in cursor.fetchall()]
        cursor.execute(
            """
            SELECT count(*) AS rows, min(start_date_utc) AS min_ts, max(start_date_utc) AS max_ts,
                   min(source_revision) AS source_revision
            FROM raw.polymarket_nba_events
            """
        )
        events = dict(cursor.fetchone())
        cursor.execute(
            """
            SELECT count(*) AS rows, min(game_start_time_utc) AS min_ts, max(game_start_time_utc) AS max_ts,
                   min(source_revision) AS source_revision
            FROM raw.polymarket_nba_markets
            """
        )
        markets = dict(cursor.fetchone())
        cursor.execute(_EVENT_COLUMNS_SQL, ("polymarket_nba_events",))
        event_columns = [dict(row) for row in cursor.fetchall()]
        cursor.execute(_EVENT_COLUMNS_SQL, ("polymarket_nba_markets",))
        market_columns = [dict(row) for row in cursor.fetchall()]
        cursor.execute(_EVENT_COLUMNS_SQL, ("nba_game_crosswalk",))
        crosswalk_columns = [dict(row) for row in cursor.fetchall()]
        cohort = _cohort_counts(cursor, audit_id)
        cursor.execute(
            """
            SELECT min(nba_game_date) AS min_date, max(nba_game_date) AS max_date
            FROM raw.nba_game_crosswalk
            WHERE audit_id = %s
            """,
            (audit_id,),
        )
        crosswalk_span = dict(cursor.fetchone())

    seasons_by_name: dict[str, list[str]] = {}
    for row in season_rows:
        values = row.get("seasons") or []
        seasons_by_name[row["dataset_name"]] = sorted({str(item) for item in values if item})

    columns_by_registry: dict[str, list[dict[str, Any]]] = {}
    for row in column_rows:
        columns_by_registry.setdefault(row["dataset_name"], []).append(row)
    rules_by_registry: dict[str, list[dict[str, Any]]] = {}
    for row in rule_rows:
        rules_by_registry.setdefault(row["dataset_name"], []).append({
            "use_name": row["use_name"],
            "allowed": bool(row["allowed"]),
            "predicate_sql": row["predicate_sql"],
            "lag_rule": row["lag_rule"],
        })
    mappings_by_registry: dict[str, list[dict[str, Any]]] = {}
    for row in mapping_rows:
        mappings_by_registry.setdefault(row["dataset_name"], []).append({
            "source_column": row["source_column"],
            "canonical_column": row["canonical_column"],
            "transform": row["transform"],
            "notes": row["notes"],
        })
    exceptions_by_registry: dict[str, list[dict[str, str]]] = {}
    for row in exception_rows:
        exceptions_by_registry.setdefault(row["dataset_name"], []).append({
            "exception_key": row["exception_key"],
            "description": row["description"],
        })

    datasets: list[DatasetSummary] = []
    notes: dict[str, list[str]] = {}
    primary_keys: dict[str, list[str]] = {}
    columns: dict[str, list[dict[str, Any]]] = {}
    rules: dict[str, list[dict[str, Any]]] = {}
    mappings: dict[str, list[dict[str, Any]]] = {}
    exceptions: dict[str, list[dict[str, str]]] = {}

    for row in definitions:
        summary = _nba_summary(row, seasons_by_name.get(row["dataset_name"], []))
        datasets.append(summary)
        logical = summary.name
        primary_keys[logical] = list(row["primary_key_columns"] or [])
        columns[logical] = columns_by_registry.get(row["dataset_name"], [])
        rules[logical] = rules_by_registry.get(row["dataset_name"], [])
        mappings[logical] = mappings_by_registry.get(row["dataset_name"], [])
        exceptions[logical] = exceptions_by_registry.get(row["dataset_name"], [])
        extra = [text for text in (row.get("missing_data_note"), row.get("coverage_note"), row.get("lake_notes")) if text]
        if summary.kind == "derived_view":
            extra.append(
                "Derived SQL projection of nba.player_season_stats. Counting stats are rescaled. "
                "Rates, gp, and poss are not. A zero denominator stays null. Not a second physical file "
                "and not independently validated."
            )
            source_columns = columns_by_registry.get("nba_player_season_stats", [])
            columns[logical] = source_columns
            rules[logical] = rules_by_registry.get(row["dataset_name"], [])
        notes[logical] = extra
        if summary.kind == "physical":
            alias = _raw_alias(summary)
            datasets.append(alias)

    for row in polymarket_lake:
        logical = _POLYMARKET_LAKE.get(row["dataset_name"])
        if logical is None:
            continue
        summary = _polymarket_summary(row, seasons_by_name.get(row["dataset_name"], []))
        datasets.append(summary)
        columns[logical] = polymarket_columns(logical)
        rules[logical] = _polymarket_rules(logical)
        notes[logical] = [catalog.ORDER_BOOK_LIMITATION] if logical == "polymarket.prices" else [
            "Trade timestamps and original identifiers are preserved. A trade is not the sampled price series."
        ]
        primary_keys[logical] = ["condition_id", "timestamp_utc", "source_row_number"] if logical.endswith("prices") else [
            "transaction_hash",
            "source_row_number",
            "source_season",
        ]

    event_summary = _relational_summary(
        name="polymarket.events",
        registry_name="polymarket_nba_events",
        description="Polymarket NBA events. start_date_utc is the event record start, not NBA tip-off.",
        category="market_event",
        grain="One row per Polymarket event.",
        provider="huggingface/epinnock/polymarket-nba",
        storage="postgresql raw.polymarket_nba_events",
        row_count=int(events["rows"]),
        source_revision=events.get("source_revision"),
        start=events.get("min_ts"),
        end=events.get("max_ts"),
        coverage_kind="start_date_utc",
        approval_scope="relational_source_of_truth",
    )
    market_summary = _relational_summary(
        name="polymarket.markets",
        registry_name="polymarket_nba_markets",
        description="Polymarket NBA markets. game_start_time_utc is the published game start, not actual tip-off.",
        category="market_contract",
        grain="One row per Polymarket market condition.",
        provider="huggingface/epinnock/polymarket-nba",
        storage="postgresql raw.polymarket_nba_markets",
        row_count=int(markets["rows"]),
        source_revision=markets.get("source_revision"),
        start=markets.get("min_ts"),
        end=markets.get("max_ts"),
        coverage_kind="game_start_time_utc",
        approval_scope="relational_source_of_truth",
    )
    verified_rows = cohort.get("high_confidence", {}).get("rows", 0)
    crosswalk_summary = _relational_summary(
        name="crosswalk.game_mappings",
        registry_name="nba_game_crosswalk",
        description=(
            "NBA schedule game to Polymarket event. The default research view is the verified "
            "high-confidence cohort. Ambiguous events stay labeled and are excluded from that view."
        ),
        category="game_crosswalk",
        grain="One crosswalk row per candidate, verified, ambiguous, or unmatched relationship.",
        provider="tradelab",
        storage="postgresql raw.nba_game_crosswalk",
        row_count=sum(item.get("rows", 0) for item in cohort.values()),
        source_revision=audit_id,
        start=crosswalk_span.get("min_date"),
        end=crosswalk_span.get("max_date"),
        coverage_kind="nba_game_date",
        approval_scope="verified_high_confidence_only",
        temporal_eligibility="scheduled_tip_not_actual",
        validated=verified_rows > 0,
        validation_status="pass" if verified_rows > 0 else "not_run",
    )
    for summary, info_columns, rule_set, note in (
        (event_summary, event_columns, _event_rules(), ["start_date_utc is not tip-off."]),
        (market_summary, market_columns, _market_rules(), ["game_start_time_utc is Polymarket's published start, not actual tip-off."]),
        (
            crosswalk_summary,
            crosswalk_columns,
            _crosswalk_rules(),
            [
                "Verified rows require equal scheduled timestamps and one-to-one ids.",
                "Six-style ambiguous holds are match_status rejected_ambiguous and are not verified.",
                f"Current verified rows: {verified_rows}.",
            ],
        ),
    ):
        datasets.append(summary)
        logical = summary.name
        columns[logical] = [_information_column(column) for column in info_columns]
        rules[logical] = rule_set
        notes[logical] = note
        if logical == "crosswalk.game_mappings":
            primary_keys[logical] = ["crosswalk_id"]
        elif logical == "polymarket.events":
            primary_keys[logical] = ["event_id"]
        else:
            primary_keys[logical] = ["condition_id"]

    source_stats = next((item for item in datasets if item.name == "nba.player_season_stats"), None)
    if source_stats is not None:
        for summary in datasets:
            if summary.kind == "derived_view" and not summary.source_revision:
                summary.source_revision = source_stats.source_revision
    for summary in datasets:
        if summary.kind == "alias":
            continue
        for rule in rules.get(summary.name, []):
            text = rule.get("lag_rule")
            if text and text not in summary.additional_temporal_restrictions:
                summary.additional_temporal_restrictions.append(text)
    by_name = {item.name: item for item in datasets}
    for summary in datasets:
        physical = by_name.get(summary.physical_dataset or "")
        if summary.kind == "alias" and physical is not None:
            summary.additional_temporal_restrictions = list(physical.additional_temporal_restrictions)
    return {
        "datasets": datasets,
        "datasets_by_name": by_name,
        "columns": columns,
        "rules": rules,
        "mappings": mappings,
        "exceptions": exceptions,
        "notes": notes,
        "primary_keys": primary_keys,
    }


def _nba_summary(row: dict[str, Any], file_seasons: list[str]) -> DatasetSummary:
    spec = by_source_dataset().get(row["source_dataset"], {})
    logical = logical_name(row["dataset_name"])
    coverage = row.get("coverage") or {}
    end_years = [int(year) for year in (coverage.get("seasons") or [])]
    if not end_years and row.get("season_end_year_min") and row.get("season_end_year_max"):
        end_years = list(range(int(row["season_end_year_min"]), int(row["season_end_year_max"]) + 1))
    labels = sorted(set(file_seasons) | {season_label(year) for year in end_years})
    kind = "derived_view" if row["layer"] == "derived_view" else "physical"
    quality = row["data_quality_status"]
    approved = (
        kind == "physical"
        and row["research_approval"] == "approved"
        and quality == "pass"
        and row["overall_result"] == "pass"
    )
    start = coverage.get("game_date_min")
    end = coverage.get("game_date_max")
    coverage_kind = "game_date"
    if start is None and row.get("min_timestamp_utc") is not None:
        start = row["min_timestamp_utc"]
        end = row["max_timestamp_utc"]
        coverage_kind = "timestamp_utc"
    restrictions = [row["temporal_eligibility"]]
    lake_status = row.get("lake_status")
    available = kind == "derived_view" or lake_status == "validated"
    return DatasetSummary(
        name=logical,
        registry_name=row["dataset_name"],
        description=row["description"],
        provider=row.get("source_name") or "llimllib/nba_data",
        category=str(spec.get("family") or row["source_key"]),
        grain=row["grain"],
        kind=kind,
        source_revision=row.get("lake_source_revision") or row.get("status_source_revision"),
        curated_revision=row.get("curated_revision"),
        seasons=labels,
        season_end_years=end_years,
        date_coverage={"start": _text(start), "end": _text(end), "kind": coverage_kind if start else None},
        row_count=None if kind == "derived_view" else row.get("row_count"),
        storage_location=(
            "derived view over nba.player_season_stats"
            if kind == "derived_view"
            else (row.get("relative_path") or "gs://tradelab-data-lake")
        ),
        validation_status=str(row.get("overall_result") or quality),
        data_quality_status=quality,
        available=available,
        validated=kind == "physical" and quality == "pass" and row["overall_result"] == "pass",
        historically_research_approved=approved,
        pregame_research_approved=False,
        live_research_approved=False,
        retrospective_only=row["temporal_eligibility"] in RETROSPECTIVE_ELIGIBILITY,
        additional_temporal_restrictions=restrictions,
        temporal_eligibility=row["temporal_eligibility"],
        query_view=logical,
        approval_scope="nba_historical_validation" if approved else "not_approved",
        physical_dataset=logical if kind == "physical" else "nba.player_season_stats",
    )


def _raw_alias(summary: DatasetSummary) -> DatasetSummary:
    source = summary.name.split(".", 1)[1]
    name = f"nba.raw_{source}"
    return DatasetSummary(
        name=name,
        registry_name=summary.registry_name,
        description=f"Raw Parquet view of {summary.name}. Source columns only, plus source_revision. Not a second dataset.",
        provider=summary.provider,
        category=summary.category,
        grain=summary.grain,
        kind="alias",
        source_revision=summary.source_revision,
        curated_revision=None,
        seasons=list(summary.seasons),
        season_end_years=list(summary.season_end_years),
        date_coverage=dict(summary.date_coverage),
        row_count=summary.row_count,
        storage_location=summary.storage_location,
        validation_status=summary.validation_status,
        data_quality_status=summary.data_quality_status,
        available=summary.available,
        validated=summary.validated,
        historically_research_approved=summary.historically_research_approved,
        pregame_research_approved=False,
        live_research_approved=False,
        retrospective_only=summary.retrospective_only,
        additional_temporal_restrictions=list(summary.additional_temporal_restrictions),
        temporal_eligibility=summary.temporal_eligibility,
        query_view=name,
        approval_scope=summary.approval_scope,
        physical_dataset=summary.name,
    )


def _polymarket_summary(row: dict[str, Any], seasons: list[str]) -> DatasetSummary:
    logical = _POLYMARKET_LAKE[row["dataset_name"]]
    prices = logical.endswith("prices")
    return DatasetSummary(
        name=logical,
        registry_name=row["dataset_name"],
        description=(
            "Sampled first-outcome Polymarket prices. timestamp_utc is the observation time. Gaps are not interpolated."
            if prices
            else "Polymarket trade prints. timestamp_utc is the execution time. Original identifiers are preserved."
        ),
        provider=row["source_name"],
        category="market_observation" if prices else "market_trade",
        grain="One sampled price observation." if prices else "One trade print.",
        kind="physical",
        source_revision=row["source_revision"],
        curated_revision=None,
        seasons=seasons,
        season_end_years=[],
        date_coverage={
            "start": _text(row["min_timestamp_utc"]),
            "end": _text(row["max_timestamp_utc"]),
            "kind": "timestamp_utc",
        },
        row_count=int(row["row_count"]),
        storage_location=row["relative_path"],
        validation_status=row["status"],
        data_quality_status=row["status"],
        available=row["status"] == "validated",
        validated=row["status"] == "validated",
        historically_research_approved=row["status"] == "validated",
        pregame_research_approved=False,
        live_research_approved=False,
        retrospective_only=False,
        additional_temporal_restrictions=[
            "first_outcome_token_only" if prices else "execution_timestamp_preserved",
            "not_an_order_book",
        ],
        temporal_eligibility="market_observation_time" if prices else "trade_execution_time",
        query_view=logical,
        approval_scope="lake_manifest",
        physical_dataset=logical,
    )


def _relational_summary(**kwargs: Any) -> DatasetSummary:
    return DatasetSummary(
        name=kwargs["name"],
        registry_name=kwargs["registry_name"],
        description=kwargs["description"],
        provider=kwargs["provider"],
        category=kwargs["category"],
        grain=kwargs["grain"],
        kind="relational",
        source_revision=kwargs.get("source_revision"),
        curated_revision=None,
        seasons=[],
        season_end_years=[],
        date_coverage={
            "start": _text(kwargs.get("start")),
            "end": _text(kwargs.get("end")),
            "kind": kwargs.get("coverage_kind"),
        },
        row_count=kwargs["row_count"],
        storage_location=kwargs["storage"],
        validation_status=kwargs.get("validation_status", "imported"),
        data_quality_status="not_nba_gate",
        available=True,
        validated=bool(kwargs.get("validated", True)),
        historically_research_approved=True,
        pregame_research_approved=False,
        live_research_approved=False,
        retrospective_only=False,
        additional_temporal_restrictions=[kwargs.get("temporal_eligibility", "see_column_clocks")],
        temporal_eligibility=kwargs.get("temporal_eligibility", "see_column_clocks"),
        query_view=kwargs["name"],
        approval_scope=kwargs["approval_scope"],
        physical_dataset=None,
    )


def _enrich_column(registry_name: str, column: dict[str, Any]) -> dict[str, Any]:
    # Prefer the PostgreSQL registry when a sync has written definition_status.
    if column.get("definition_status") and column.get("definition"):
        return {
            "column_name": column["column_name"],
            "sql_type": column.get("sql_type"),
            "nullable": column.get("nullable"),
            "temporal_class": column.get("temporal_class"),
            "definition": column["definition"],
            "unit": column.get("unit"),
            "timestamp_role": column.get("timestamp_role"),
            "origin": column.get("origin") or "source_native",
            "is_primary_key": bool(column.get("is_primary_key")),
            "registered_definition": column.get("definition"),
            "definition_status": column.get("definition_status"),
            "definition_source": column.get("definition_source"),
            "known_limitations": column.get("known_limitations"),
            "copied_from": None,
        }
    if column.get("origin") in {"source", "hive", "view", "information_schema", "source_native"} and column.get("definition"):
        enriched = dict(column)
    else:
        meaning = definition_for(
            registry_name,
            column["column_name"],
            str(column.get("sql_type") or ""),
            column.get("temporal_class"),
        )
        enriched = {
            "column_name": column["column_name"],
            "sql_type": column.get("sql_type"),
            "nullable": column.get("nullable"),
            "temporal_class": column.get("temporal_class"),
            "definition": meaning["definition"],
            "unit": column.get("unit") or meaning["unit"],
            "timestamp_role": meaning.get("timestamp_role") or column.get("timestamp_role"),
            "origin": column.get("origin") or "source",
            "is_primary_key": bool(column.get("is_primary_key")),
            "registered_definition": column.get("definition"),
            "definition_status": meaning.get("definition_status"),
            "definition_source": meaning.get("definition_source"),
            "known_limitations": column.get("known_limitations"),
            "copied_from": None,
        }
    return enriched


def _identity_confidence(match_status: Any) -> str:
    mapping = {
        "high_confidence": "high",
        "rejected_ambiguous": "ambiguous",
        "candidate_unresolved": "unresolved",
        "unmatched_nba": "unmatched_nba",
        "unmatched_polymarket": "unmatched_polymarket",
    }
    return mapping.get(str(match_status or ""), "unknown")


def _scheduled_time_agreement(equal: Any, delta: Any) -> str:
    if equal is True and (delta == 0 or delta == 0.0):
        return "equal"
    if equal is True:
        return "equal_flag_nonzero_delta"
    if delta is None:
        return "unknown"
    try:
        seconds = float(delta)
    except (TypeError, ValueError):
        return "unknown"
    if abs(seconds) == 3600:
        return "differs_by_one_hour"
    if abs(seconds) == 86400:
        return "differs_by_one_day"
    return "differs"


def _information_column(column: dict[str, Any]) -> dict[str, Any]:
    name = column["column_name"]
    meaning = definition_for("polymarket", name, column["data_type"], _pg_temporal(name))
    if name == "game_start_time_utc":
        meaning = {
            "definition": "Polymarket's published game start. Not NBA actual tip-off. Original text remains in game_start_time.",
            "unit": None,
            "timestamp_role": "scheduled_start_time_utc",
        }
    if name == "start_date_utc":
        meaning = {
            "definition": "Event-record start. The overlap audit shows this is not tip-off.",
            "unit": None,
            "timestamp_role": None,
        }
    if name in {"nba_scheduled_start_utc", "polymarket_game_start_time_utc"}:
        meaning = {
            "definition": "Scheduled start used by the crosswalk. Equality is not actual tip-off.",
            "unit": None,
            "timestamp_role": "scheduled_start_time_utc",
        }
    return {
        "column_name": name,
        "sql_type": column["data_type"],
        "nullable": column["is_nullable"] == "YES",
        "temporal_class": _pg_temporal(name),
        "definition": meaning["definition"],
        "unit": meaning["unit"],
        "timestamp_role": meaning["timestamp_role"],
        "origin": "information_schema",
        "is_primary_key": False,
        "registered_definition": None,
        "copied_from": None,
    }


def _pg_temporal(name: str) -> str | None:
    if name in {"start_time", "game_start_time_utc", "nba_scheduled_start_utc", "polymarket_game_start_time_utc"}:
        return "scheduled_time"
    if name in {"report_time", "published_at_utc", "updated_at"}:
        return "publication_time"
    if name in {"fetched_at", "collected_at_utc", "imported_at"}:
        return "collection_time" if name != "imported_at" else "ingested_time"
    if name.endswith("_date") or name in {"nba_game_date", "game_date"}:
        return "calendar_date"
    if name == "timestamp_utc":
        return "actual_event_time"
    return None


def _polymarket_rules(logical: str) -> list[dict[str, Any]]:
    if logical == "polymarket.prices":
        return [{
            "use_name": "historical_performance",
            "allowed": True,
            "predicate_sql": "price.timestamp_utc < prediction_time AND do not interpolate missing prints",
            "lag_rule": "Observation time is timestamp_utc. The series is the first outcome token only and is not an order book.",
        }, {
            "use_name": "pregame_prediction",
            "allowed": False,
            "predicate_sql": None,
            "lag_rule": "Pregame research is not approved. A price before tip is still not an executable fill.",
        }, {
            "use_name": "live_prediction",
            "allowed": False,
            "predicate_sql": None,
            "lag_rule": "Live research is not approved.",
        }]
    return [{
        "use_name": "historical_performance",
        "allowed": True,
        "predicate_sql": "trade.timestamp_utc < prediction_time",
        "lag_rule": "Execution time and original identifiers stay on the row.",
    }, {
        "use_name": "pregame_prediction",
        "allowed": False,
        "predicate_sql": None,
        "lag_rule": "Pregame research is not approved.",
    }, {
        "use_name": "live_prediction",
        "allowed": False,
        "predicate_sql": None,
        "lag_rule": "Live research is not approved.",
    }]


def _event_rules() -> list[dict[str, Any]]:
    return [{
        "use_name": "historical_performance",
        "allowed": True,
        "predicate_sql": "join on event_id; do not treat start_date_utc as tip-off",
        "lag_rule": "Event metadata. start_date_utc is not the NBA tip.",
    }]


def _market_rules() -> list[dict[str, Any]]:
    return [{
        "use_name": "historical_performance",
        "allowed": True,
        "predicate_sql": "join markets to prices on condition_id and to the crosswalk on event_id",
        "lag_rule": "game_start_time_utc is the published start, not actual tip-off.",
    }]


def _crosswalk_rules() -> list[dict[str, Any]]:
    return [{
        "use_name": "historical_performance",
        "allowed": True,
        "predicate_sql": "match_status = 'high_confidence'",
        "lag_rule": "Use verified rows by default. Ambiguous rows require an explicit status. Scheduled equality is not tip-off.",
    }]


def _required_filters(summary: DatasetSummary) -> list[str]:
    filters = []
    if summary.kind == "physical" and summary.name.startswith("nba."):
        filters.append("Prefer a season or game_id filter. Season is the publisher end year.")
    if summary.name in {"nba.game_events", "nba.game_rotations", "nba.player_details"}:
        filters.append("Filter on season and game_id. These tables are large, and the clock columns are not UTC.")
    if summary.name == "polymarket.prices" or summary.name == "polymarket.trades":
        filters.append("Filter on source_season or observation_month so DuckDB can skip other Parquet partitions.")
    if summary.name == "nba.injury_report":
        filters.append("Keep report_time < prediction_time. Do not fill players who are absent from the report.")
    if summary.name == "crosswalk.game_mappings":
        filters.append("Use crosswalk.verified_games or status='verified' unless ambiguous rows were requested.")
    return filters


def _example_sql(summary: DatasetSummary) -> list[str]:
    name = summary.name
    if name == "polymarket.prices":
        return [
            "SELECT timestamp_utc, price, fidelity, condition_id "
            "FROM polymarket.prices "
            "WHERE source_season = '2024-25' AND observation_month = '2024-10' AND fidelity = 'hourly' "
            "LIMIT 10"
        ]
    if name == "nba.team_game_logs":
        return [
            "SELECT game_id, game_date, team_id, pts, opp_team_id "
            "FROM nba.team_game_logs WHERE season = 2025 AND team_id = '1610612738' "
            "ORDER BY game_date LIMIT 10"
        ]
    if name == "nba.injury_report":
        return [
            "SELECT report_time, game_id, player_id, status "
            "FROM nba.injury_report "
            "WHERE season = 2025 AND game_id = '0022400061' "
            "AND report_time < TIMESTAMPTZ '2024-10-22 23:30:00+00' LIMIT 20"
        ]
    if name == "crosswalk.game_mappings":
        return ["SELECT nba_game_id, polymarket_event_id, match_method, start_time_equal FROM crosswalk.verified_games LIMIT 10"]
    return [f"SELECT * FROM {summary.query_view} LIMIT 10"]


def _season_matches(summary: DatasetSummary, season: str | int) -> bool:
    text = str(season)
    if text in summary.seasons or text in {str(year) for year in summary.season_end_years}:
        return True
    if text.isdigit():
        return season_label(int(text)) in summary.seasons
    return False


def _require(snapshot: dict[str, Any], name: str) -> DatasetSummary:
    logical = resolve_name(name)
    found = snapshot["datasets_by_name"].get(logical)
    if found is None:
        raise ResearchQueryError(f"Unknown dataset {name}. Call list_datasets to see registered names.")
    return found


def _relations_to_datasets(relations: list[tuple[str, str, str]], snapshot: dict[str, Any]) -> list[str]:
    names: list[str] = []
    known = snapshot["datasets_by_name"]
    for catalog_name, schema, table in relations:
        if schema == "nba":
            candidate = f"nba.{table}"
        elif schema == "polymarket":
            candidate = f"polymarket.{table}"
        elif schema == "crosswalk" or table == "nba_game_crosswalk":
            candidate = "crosswalk.game_mappings"
        elif table in {"prices", "trades", "events", "markets"}:
            candidate = f"polymarket.{table}"
        elif table.startswith("raw_nba_"):
            candidate = "nba.raw_" + table[len("raw_nba_"):]
        elif table.startswith("nba_"):
            candidate = "nba." + table[4:]
        else:
            continue
        if candidate.startswith("nba.raw_"):
            physical = "nba." + candidate[len("nba.raw_"):]
            candidate = physical if physical in known else candidate
        if candidate in known and candidate not in names:
            names.append(candidate)
    return names


def _query_warnings(snapshot: dict[str, Any], names: list[str], prediction_time: str | datetime | None) -> list[str]:
    warnings: list[str] = []
    for name in names:
        summary = snapshot["datasets_by_name"].get(name)
        if summary is None:
            continue
        if summary.retrospective_only:
            warnings.append(f"{name} is retrospective ({summary.temporal_eligibility}).")
        if summary.temporal_eligibility == "game_clock_not_utc":
            warnings.append(f"{name} uses game-clock seconds, not UTC. Do not align those rows to Polymarket timestamps.")
        if summary.temporal_eligibility == "postgame_results_prior_game_lag_only":
            warnings.append(
                f"{name} is a final result. Use a row only when its game_date is strictly before the prediction. "
                "This query was not rewritten."
            )
        if summary.temporal_eligibility == "scheduled_tip_not_actual":
            warnings.append(f"{name} start times are scheduled tip, not actual tip-off.")
        if name == "polymarket.prices":
            warnings.append(
                "polymarket.prices is the sampled first outcome token. Do not interpolate missing observations. It is not an order book."
            )
        if name == "polymarket.trades":
            warnings.append(
                "polymarket.trades keeps execution timestamps and original identifiers. A trade price is not the sampled price series."
            )
        if summary.temporal_eligibility == "retrospective_lines_no_availability_clock":
            warnings.append(f"{name} has no odds observation time. Closing lines are retrospective.")
        if summary.temporal_eligibility == "postgame_label_not_pregame_status":
            warnings.append(f"{name} participation labels are retrospective, not pregame injury status.")
        if summary.temporal_eligibility == "publication_time_before_prediction":
            warnings.append(
                f"{name} rows are available only after report_time. This query was not rewritten to apply that cutoff."
            )
        if summary.kind == "derived_view":
            warnings.append(f"{name} is a derived view, not a physical dataset, and it is not independently validated.")
        if not summary.historically_research_approved:
            warnings.append(f"{name} is not historically research-approved.")
    if prediction_time is not None:
        warnings.append(
            "prediction_time was recorded and no rows were removed. Apply each dataset predicate before treating rows as features."
        )
    return _unique(warnings)


def _quality_warnings(snapshot: dict[str, Any], names: list[str]) -> list[str]:
    warnings = []
    for name in names:
        summary = snapshot["datasets_by_name"].get(name)
        if summary is None:
            continue
        if summary.data_quality_status not in {"pass", "validated", "not_nba_gate"}:
            warnings.append(f"{name} data_quality_status is {summary.data_quality_status}.")
        if summary.kind == "derived_view":
            warnings.append(f"{name} has no independent data-quality pass.")
    return _unique(warnings)


def _revisions(snapshot: dict[str, Any], names: list[str], storage: Mapping[str, Any]) -> dict[str, dict[str, str | None]]:
    source: dict[str, str | None] = {}
    curated: dict[str, str | None] = {}
    for name in names:
        summary = snapshot["datasets_by_name"].get(name)
        if summary is None:
            continue
        source[name] = summary.source_revision
        curated[name] = summary.curated_revision
    if storage.get("revision"):
        source["polymarket_lake"] = str(storage["revision"])
    return {"source": source, "curated": curated}


def _cohort_counts(cursor, audit_id: str) -> dict[str, dict[str, int]]:
    cursor.execute(
        """
        SELECT match_status,
               count(*) AS rows,
               count(DISTINCT polymarket_event_id) AS events,
               count(DISTINCT nba_game_id) AS games
        FROM raw.nba_game_crosswalk
        WHERE audit_id = %s
        GROUP BY match_status
        """,
        (audit_id,),
    )
    counts = {}
    for row in cursor.fetchall():
        item = dict(row)
        counts[item["match_status"]] = {
            "rows": int(item["rows"]),
            "events": int(item["events"]),
            "games": int(item["games"]),
        }
    return counts


def _execute(connection, sql: str, params: list[Any], timeout: float):
    timer = threading.Timer(timeout, connection.interrupt)
    timer.daemon = True
    timer.start()
    try:
        cursor = connection.execute(sql, params)
        rows = cursor.fetchall()
        description = cursor.description
    except duckdb.InterruptException as exc:
        raise ResearchQueryError(f"Query exceeded the execution limit of {timeout:g} seconds.") from exc
    except duckdb.Error as exc:
        message = str(exc).lower()
        if "interrupt" in message or "cancel" in message:
            raise ResearchQueryError(f"Query exceeded the execution limit of {timeout:g} seconds.") from None
        raise
    finally:
        timer.cancel()
    return rows, description, 0.0


def _column_meta(description) -> list[dict[str, str]]:
    columns = []
    for item in description or []:
        name = item[0]
        type_name = item[1] if len(item) > 1 else ""
        columns.append({"name": str(name), "type": str(type_name)})
    return columns


def _row_dict(columns: list[dict[str, str]], row: Sequence[Any]) -> dict[str, Any]:
    return {column["name"]: _jsonable(value) for column, value in zip(columns, row)}


def _neighbor_months(value: str | date) -> list[str]:
    if isinstance(value, str):
        played = date.fromisoformat(value[:10])
    else:
        played = value
    months = []
    for delta in (-1, 0, 1):
        month = played.month + delta
        year = played.year
        if month < 1:
            month, year = 12, year - 1
        elif month > 12:
            month, year = 1, year + 1
        months.append(f"{year:04d}-{month:02d}")
    return months


def _strip_semicolon(sql: str) -> str:
    text = sql.strip()
    if text.endswith(";"):
        text = text[:-1].rstrip()
    return text


def _text(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).isoformat()
    if isinstance(value, date):
        return value.isoformat()
    return str(value)


def _jsonable(value: Any) -> Any:
    if isinstance(value, dict):
        return {str(key): _jsonable(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_jsonable(item) for item in value]
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).isoformat() if value.tzinfo else value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Decimal):
        return str(value)
    return value


def _unique(items: list[str]) -> list[str]:
    seen: set[str] = set()
    ordered = []
    for item in items:
        if item and item not in seen:
            seen.add(item)
            ordered.append(item)
    return ordered


_DEFINITION_SQL = """
SELECT
    d.dataset_definition_id,
    d.dataset_name,
    d.source_dataset,
    d.source_key,
    d.layer,
    d.grain,
    d.description,
    d.primary_key_columns,
    d.season_partitioned,
    d.season_end_year_min,
    d.season_end_year_max,
    d.data_quality_status,
    d.temporal_eligibility,
    d.missing_data_note,
    d.coverage_note,
    s.research_approval,
    s.overall_result,
    s.source_revision AS status_source_revision,
    l.source_name,
    l.source_revision AS lake_source_revision,
    l.relative_path,
    l.row_count,
    l.status AS lake_status,
    l.min_timestamp_utc,
    l.max_timestamp_utc,
    l.notes AS lake_notes,
    run.curated_revision,
    cov.observed AS coverage
FROM raw.dataset_definitions AS d
JOIN raw.dataset_research_status AS s
  ON s.dataset_definition_id = d.dataset_definition_id
LEFT JOIN LATERAL (
    SELECT source_name, source_revision, relative_path, row_count, status,
           min_timestamp_utc, max_timestamp_utc, notes
    FROM raw.lake_datasets AS lake
    WHERE lake.dataset_name = d.dataset_name
    ORDER BY lake.imported_at DESC
    LIMIT 1
) AS l ON true
LEFT JOIN LATERAL (
    SELECT curated_revision
    FROM raw.dataset_validation_runs AS r
    WHERE r.dataset_definition_id = d.dataset_definition_id
    ORDER BY r.finished_at DESC NULLS LAST, r.validation_run_id DESC
    LIMIT 1
) AS run ON true
LEFT JOIN LATERAL (
    SELECT c.observed
    FROM raw.dataset_validation_checks AS c
    JOIN raw.dataset_validation_runs AS r
      ON r.validation_run_id = c.validation_run_id
    WHERE r.dataset_definition_id = d.dataset_definition_id
      AND c.check_name = 'season_date_coverage'
    ORDER BY r.finished_at DESC NULLS LAST
    LIMIT 1
) AS cov ON true
ORDER BY d.dataset_name
"""

_COLUMN_SQL = """
SELECT d.dataset_name, c.column_name, c.sql_type, c.nullable, c.temporal_class,
       c.unit, c.definition, c.is_primary_key,
       c.timestamp_role, c.origin, c.definition_status, c.definition_source, c.known_limitations
FROM raw.dataset_columns AS c
JOIN raw.dataset_definitions AS d
  ON d.dataset_definition_id = c.dataset_definition_id
ORDER BY d.dataset_name, c.column_name
"""

_RULE_SQL = """
SELECT d.dataset_name, r.use_name, r.allowed, r.predicate_sql, r.lag_rule
FROM raw.dataset_temporal_rules AS r
JOIN raw.dataset_definitions AS d
  ON d.dataset_definition_id = r.dataset_definition_id
ORDER BY d.dataset_name, r.use_name
"""

_MAPPING_SQL = """
SELECT d.dataset_name, m.source_column, m.canonical_column, m.transform, m.notes
FROM raw.dataset_column_mappings AS m
JOIN raw.dataset_definitions AS d
  ON d.dataset_definition_id = m.dataset_definition_id
ORDER BY d.dataset_name, m.source_column
"""

_EXCEPTION_SQL = """
SELECT d.dataset_name, e.exception_key, e.description
FROM raw.dataset_validation_exceptions AS e
JOIN raw.dataset_definitions AS d
  ON d.dataset_definition_id = e.dataset_definition_id
ORDER BY d.dataset_name, e.exception_key
"""

_SEASON_SQL = """
SELECT lake.dataset_name, array_agg(DISTINCT files.source_season) AS seasons
FROM raw.lake_files AS files
JOIN raw.lake_datasets AS lake
  ON lake.dataset_id = files.dataset_id
GROUP BY lake.dataset_name
"""

_EVENT_COLUMNS_SQL = """
SELECT column_name, data_type, is_nullable
FROM information_schema.columns
WHERE table_schema = 'raw' AND table_name = %s
ORDER BY ordinal_position
"""
