"""Reusable research session: one DuckDB connection, lazy GCS, many queries.

Each agent or process owns its own :class:`ResearchSession`. Connections are
not shared across agents. A cheap lock serializes concurrent use of one session
on multiple threads; concurrent agents must open separate sessions.

PostgreSQL-only statements attach the read-only Postgres catalog and never
authenticate to GCS. Lake-backed views (NBA curated/raw Parquet, Polymarket
prices/trades) trigger GCS auth and view creation once per session. Long
sessions call :func:`query.catalog.refresh_gcs` (45-minute token policy) before
a lake query. Explicit ``storage='gcs'`` never falls back to local.

:meth:`ResearchCatalog.query` keeps its public contract and may open a short-
lived session under the hood. Prefer a long-lived session for repeated work.
"""

from __future__ import annotations

import hashlib
import threading
import time
import uuid
from datetime import datetime
from pathlib import Path
from typing import Any, Sequence

import duckdb

from ingestion.nba.spec import CROSSWALK_AUDIT_ID
from query import catalog
from query.research import (
    HARD_MAX_ROWS,
    QueryResult,
    ResearchModeError,
    ResearchProvenance,
    ResearchQueryError,
    _column_meta,
    _execute,
    _quality_warnings,
    _query_warnings,
    _relations_to_datasets,
    _revisions,
    _row_dict,
    _strip_semicolon,
    attach_logical_views,
    scrub,
)
from query.sql_guard import check_sql, research_relations
from query.temporal import parse_prediction_time, require_global_mode_approval

# Relations that require lake Parquet (GCS or local). Everything else is PostgreSQL.
_LAKE_SCHEMAS = frozenset({"nba", "polymarket"})
_LAKE_TABLES = frozenset({
    "prices", "trades",
})


def statement_needs_polymarket_lake(relations: Sequence[tuple[str, str, str]]) -> bool:
    """True when the statement reads Polymarket prices or trades Parquet."""

    for _catalog_name, schema, table in relations:
        schema = schema.lower()
        table = table.lower()
        if schema == "polymarket" and table in {"prices", "trades"}:
            return True
        if schema in {"", "main"} and table in _LAKE_TABLES:
            return True
    return False


def statement_needs_nba_lake(relations: Sequence[tuple[str, str, str]]) -> bool:
    """True when the statement reads an NBA Parquet view."""

    for _catalog_name, schema, table in relations:
        schema = schema.lower()
        table = table.lower()
        if schema == "nba":
            return True
        if schema in {"", "main"} and (
            table.startswith("nba_") or table.startswith("raw_nba_")
        ):
            return True
    return False


def statement_needs_lake(relations: Sequence[tuple[str, str, str]]) -> bool:
    """True when the statement reads any Parquet-backed lake view."""

    return statement_needs_polymarket_lake(relations) or statement_needs_nba_lake(relations)


class ResearchSession:
    """One in-memory DuckDB connection for many research queries.

    Thread-safety: one session, one connection. Concurrent calls on the same
    instance take a lock. Concurrent agents open their own sessions.

    Cleanup: call :meth:`close`, or use ``with ResearchSession() as session:``.
    ``__del__`` closes if the caller forgot. A closed session raises on use.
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
        agent_id: str | None = None,
        snapshot: dict[str, Any] | None = None,
        experiment_id: str | None = None,
        record_provenance: bool = False,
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
        self.agent_id = agent_id or "anonymous"
        self.experiment_id = experiment_id
        self.record_provenance = record_provenance
        self._lock = threading.RLock()
        self._closed = False
        self._connection: duckdb.DuckDBPyConnection | None = None
        self._postgres_attached = False
        self._polymarket_ready = False
        self._nba_ready = False
        self._logical_for_polymarket = False
        self._logical_for_nba = False
        self._snapshot = snapshot
        self._setup_seconds: dict[str, float] = {}
        self._query_count = 0

    def __enter__(self) -> "ResearchSession":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()

    def __del__(self) -> None:
        try:
            self.close()
        except Exception:
            pass

    @property
    def closed(self) -> bool:
        return self._closed

    @property
    def lake_ready(self) -> bool:
        return self._polymarket_ready or self._nba_ready

    @property
    def setup_timings(self) -> dict[str, float]:
        return dict(self._setup_seconds)

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            connection = self._connection
            self._connection = None
            if connection is not None:
                try:
                    connection.close()
                except Exception:
                    pass

    def snapshot(self) -> dict[str, Any]:
        """Catalog metadata. Cached for the life of the session."""

        with self._lock:
            self._ensure_open()
            if self._snapshot is None:
                from query.research import _load_snapshot, _readonly_postgres

                connection = _readonly_postgres()
                try:
                    self._snapshot = _load_snapshot(connection, self.crosswalk_audit_id)
                finally:
                    connection.close()
            return self._snapshot

    def query(
        self,
        sql: str,
        parameters: Sequence[Any] | None = None,
        *,
        research_mode: str | None = None,
        prediction_time: str | datetime | None = None,
        max_rows: int | None = None,
        timeout_seconds: float | None = None,
        step_type: str = "query",
        parent_step_id: str | None = None,
        save_output: str | Path | None = None,
    ) -> QueryResult:
        """Run one analytical SELECT on the reusable connection.

        Rejected statements (SQL guard, pregame/live) never open the lake.
        When ``record_provenance`` and ``experiment_id`` are set, the step is
        written even if the query is rejected or fails.
        """

        started = time.perf_counter()
        mode = research_mode.strip().lower() if research_mode else None
        assessment: dict[str, Any] | None = None
        decision = None
        params = list(parameters or [])
        limit = self.max_rows if max_rows is None else max_rows
        timeout = self.timeout_seconds if timeout_seconds is None else timeout_seconds
        try:
            if mode in {"pregame", "live"}:
                try:
                    require_global_mode_approval(mode)
                except PermissionError:
                    assessment = {
                        "research_mode": mode,
                        "eligible": False,
                        "authorized": False,
                        "rows_removed": 0,
                    }
                    raise ResearchModeError(
                        f"{mode} research is not approved. The query was not executed.",
                        assessment=assessment,
                    ) from None
            if mode not in {None, "historical"}:
                raise ResearchQueryError("research_mode must be historical, pregame, live, or omitted.")
            if limit < 1 or limit > HARD_MAX_ROWS:
                raise ResearchQueryError(f"max_rows must be between 1 and {HARD_MAX_ROWS}.")
            if timeout <= 0:
                raise ResearchQueryError("timeout_seconds must be positive.")
            decision = check_sql(sql, research_relations())
            if not decision.allowed:
                raise ResearchQueryError(decision.reason)
            with self._lock:
                self._ensure_open()
                needs_poly = statement_needs_polymarket_lake(decision.relations)
                needs_nba = statement_needs_nba_lake(decision.relations)
                if needs_poly or needs_nba:
                    self._ensure_lake(polymarket=needs_poly, nba=needs_nba)
                else:
                    self._ensure_postgres()
                snapshot = self.snapshot()
                logical_names = _relations_to_datasets(decision.relations, snapshot)
                warnings = _query_warnings(snapshot, logical_names, prediction_time)
                quality = _quality_warnings(snapshot, logical_names)
                wrapped = f"SELECT * FROM ({_strip_semicolon(sql)}) AS research_result LIMIT ?"
                connection = self._connection
                assert connection is not None
                rows, description, _ = _execute(connection, wrapped, [*params, limit + 1], timeout)
                storage = self._storage_metadata(needs_poly)
            elapsed = time.perf_counter() - started
            truncated = len(rows) > limit
            kept = rows[:limit]
            columns = _column_meta(description)
            payload = [_row_dict(columns, row) for row in kept]
            if truncated:
                warnings.append(f"Result truncated to {limit} rows.")
            revisions = _revisions(snapshot, logical_names, storage)
            provenance = ResearchProvenance(
                transformation_id="rq_" + uuid.uuid4().hex[:16],
                query_hash=hashlib.sha256(_strip_semicolon(sql).encode("utf-8")).hexdigest(),
                dataset_names=logical_names,
                source_revisions={name: revisions["source"].get(name) for name in logical_names},
                curated_revisions={name: revisions["curated"].get(name) for name in logical_names},
                crosswalk_revision=self.crosswalk_audit_id if "crosswalk.game_mappings" in logical_names else None,
                prediction_time=parse_prediction_time(prediction_time).isoformat() if prediction_time else None,
                validation_status={
                    name: snapshot["datasets_by_name"][name].validation_status
                    for name in logical_names
                    if name in snapshot["datasets_by_name"]
                },
                execution_seconds=round(elapsed, 6),
                row_count=len(payload),
                truncated=truncated,
                warnings=warnings,
                exceptions=[],
                parameter_count=len(params),
            )
            result = QueryResult(
                columns=columns,
                rows=payload,
                row_count=len(payload),
                truncated=truncated,
                execution_seconds=provenance.execution_seconds,
                revisions={
                    **revisions["source"],
                    "polymarket_backend": None if storage.get("backend") is None else str(storage.get("backend")),
                    "polymarket_revision": None if storage.get("revision") is None else str(storage.get("revision")),
                    "polymarket_fallback": bool(storage.get("fallback")),
                },
                temporal_warnings=warnings,
                data_quality_warnings=quality,
                provenance=provenance,
            )
            output_meta = None
            if save_output is not None:
                from query.provenance_store import save_result_parquet

                output_meta = save_result_parquet(result, save_output)
            self._query_count += 1
            self._maybe_record_step(
                sql=sql,
                params=params,
                step_type=step_type,
                parent_step_id=parent_step_id,
                research_mode=mode,
                prediction_time=prediction_time,
                result=result,
                execution_status="succeeded",
                output_meta=output_meta,
            )
            return result
        except (ResearchModeError, ResearchQueryError) as exc:
            self._maybe_record_step(
                sql=sql,
                params=params,
                step_type=step_type,
                parent_step_id=parent_step_id,
                research_mode=mode,
                prediction_time=prediction_time,
                result=None,
                execution_status="rejected" if isinstance(exc, ResearchModeError) or (
                    decision is not None and not decision.allowed
                ) else "failed",
                error=exc,
                assessment=getattr(exc, "assessment", assessment),
                runtime=round(time.perf_counter() - started, 6),
            )
            raise
        except Exception as exc:
            wrapped = ResearchQueryError(scrub(str(exc)))
            self._maybe_record_step(
                sql=sql,
                params=params,
                step_type=step_type,
                parent_step_id=parent_step_id,
                research_mode=mode,
                prediction_time=prediction_time,
                result=None,
                execution_status="failed",
                error=wrapped,
                assessment=assessment,
                runtime=round(time.perf_counter() - started, 6),
            )
            raise wrapped from None

    # --- internals -----------------------------------------------------------------

    def _ensure_open(self) -> None:
        if self._closed:
            raise ResearchQueryError("This research session is closed.")
        if self._connection is None:
            self._connection = duckdb.connect(database=":memory:")
            try:
                self._connection.execute("SET memory_limit = '4GB'")
                try:
                    self._connection.execute("SET enable_progress_bar = false")
                except duckdb.Error:
                    pass
                try:
                    self._connection.execute("SET enable_http_metadata_cache = true")
                except duckdb.Error:
                    pass
            except Exception:
                self._connection.close()
                self._connection = None
                raise

    def _ensure_postgres(self) -> None:
        self._ensure_open()
        if self._postgres_attached:
            return
        assert self._connection is not None
        started = time.perf_counter()
        catalog._attach_postgres(self._connection)  # noqa: SLF001 - shared helper
        self._connection.execute("CREATE VIEW events AS SELECT * FROM pg.raw.polymarket_nba_events")
        self._connection.execute("CREATE VIEW markets AS SELECT * FROM pg.raw.polymarket_nba_markets")
        # Crosswalk views only (no lake Parquet).
        attach_logical_views(self._connection, self.crosswalk_audit_id)
        self._setup_seconds["postgres_attach"] = round(time.perf_counter() - started, 6)
        self._postgres_attached = True

    def _ensure_lake(self, *, polymarket: bool = True, nba: bool = True) -> None:
        """Open only the lake backends the statement needs.

        Polymarket-only SQL does not create the 32 NBA views. NBA-only SQL still
        authenticates GCS (NBA Parquet lives there) but skips Polymarket globs
        when prices/trades were not referenced.
        """

        self._ensure_open()
        assert self._connection is not None
        self._ensure_postgres()
        storage = catalog._lake_storage(self.storage)  # noqa: SLF001
        if storage == "gcs" and (self._polymarket_ready or self._nba_ready):
            catalog.refresh_gcs(self._connection)
        started = time.perf_counter()
        if polymarket and not self._polymarket_ready:
            from ingestion.huggingface_polymarket_nba import REVISION as POLYMARKET_REVISION

            pinned = self.polymarket_revision or POLYMARKET_REVISION
            poly_started = time.perf_counter()
            backend, fallback = catalog._open_parquet(  # noqa: SLF001
                self._connection, pinned, storage, True,
            )
            if storage == "gcs" and (backend != "gcs" or fallback):
                raise ResearchQueryError(
                    f"Could not open gs://{catalog.gcs_bucket()} for revision {pinned}. "
                    "GCS mode does not fall back to local Parquet files."
                )
            catalog._record_storage(self._connection, backend, pinned, fallback)  # noqa: SLF001
            self._setup_seconds["polymarket_views"] = round(time.perf_counter() - poly_started, 6)
            self._polymarket_ready = True
        elif nba and not self._nba_ready and not self._polymarket_ready:
            # NBA Parquet is on GCS. Authenticate without binding Polymarket globs.
            if storage == "gcs":
                auth_started = time.perf_counter()
                catalog.configure_gcs(self._connection)
                self._setup_seconds["gcs_auth"] = round(time.perf_counter() - auth_started, 6)
            from ingestion.huggingface_polymarket_nba import REVISION as POLYMARKET_REVISION

            pinned = self.polymarket_revision or POLYMARKET_REVISION
            catalog._record_storage(self._connection, "gcs" if storage == "gcs" else "local", pinned, False)  # noqa: SLF001
        if nba and not self._nba_ready:
            from query.nba import create_nba_views

            nba_started = time.perf_counter()
            create_nba_views(
                self._connection,
                source_revision=self.nba_source_revision,
                curated_revision=self.nba_curated_revision,
            )
            self._setup_seconds["create_nba_views"] = round(time.perf_counter() - nba_started, 6)
            self._nba_ready = True
        refresh_logical = (
            (self._nba_ready and not self._logical_for_nba)
            or (self._polymarket_ready and not self._logical_for_polymarket)
        )
        if refresh_logical:
            logical_started = time.perf_counter()
            attach_logical_views(self._connection, self.crosswalk_audit_id)
            self._setup_seconds["attach_logical_views"] = round(
                self._setup_seconds.get("attach_logical_views", 0.0) + (time.perf_counter() - logical_started),
                6,
            )
            self._logical_for_nba = self._nba_ready
            self._logical_for_polymarket = self._polymarket_ready
        self._setup_seconds["lake_setup_total"] = round(
            self._setup_seconds.get("lake_setup_total", 0.0) + (time.perf_counter() - started),
            6,
        )

    def _storage_metadata(self, needs_lake: bool) -> dict[str, object]:
        if not needs_lake or self._connection is None:
            return {"backend": None, "revision": None, "fallback": False}
        try:
            return catalog.storage_metadata(self._connection)
        except RuntimeError:
            return {"backend": None, "revision": None, "fallback": False}

    def _maybe_record_step(self, **kwargs: Any) -> None:
        if not self.record_provenance or not self.experiment_id:
            return
        try:
            from query.provenance_store import record_step_from_query

            record_step_from_query(experiment_id=self.experiment_id, agent_id=self.agent_id, **kwargs)
        except Exception as exc:  # provenance must not hide a query result
            # Surface as a warning on the result when we have one.
            result = kwargs.get("result")
            if isinstance(result, QueryResult):
                result.temporal_warnings.append(f"Provenance write failed: {scrub(str(exc))}")
