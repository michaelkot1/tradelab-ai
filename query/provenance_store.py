"""Persistent research provenance: experiments and steps in PostgreSQL.

Writes only to ``raw.research_experiments`` and ``raw.research_steps``. Never
stores query result rows, bound parameter values, credentials, or tokens.
Outputs live as local Parquet under a configurable research-outputs directory
(default ``~/.tradelab/research-outputs``, never the data lake).

Opt-in: pass ``record_provenance=True`` and an ``experiment_id`` to a
:class:`query.session.ResearchSession`, or call the helpers here directly.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import uuid
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Mapping, Sequence

from psycopg2.extras import RealDictCursor, Json

from query.research import QueryResult, ResearchQueryError, scrub

_SECRET_RE = re.compile(
    r"(password|bearer_token|bearer)\s*[=:]\s*\S+|ya29\.[0-9A-Za-z\-_]+",
    re.IGNORECASE,
)
_LAKE_FORBIDDEN = ("gs://tradelab-data-lake", "s3://tradelab-data-lake")


def research_output_root() -> Path:
    override = os.environ.get("TRADELAB_RESEARCH_OUTPUT_ROOT")
    if override:
        return Path(override).expanduser().resolve()
    return (Path.home() / ".tradelab" / "research-outputs").resolve()


def _writable_postgres():
    from ingestion.db import connect

    connection = connect()
    connection.rollback()
    connection.set_session(readonly=False, autocommit=False)
    return connection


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
    if isinstance(value, uuid.UUID):
        return str(value)
    return value


def parameter_manifest(parameters: Sequence[Any] | None) -> list[dict[str, Any]]:
    """Names/positions and Python types only. Values are never included."""

    manifest = []
    for index, value in enumerate(parameters or []):
        manifest.append({
            "position": index,
            "type": type(value).__name__,
            "value_stored": False,
        })
    return manifest


def result_fingerprint(result: QueryResult) -> str:
    """SHA-256 of the returned rows in returned order. Stable JSON encoding."""

    payload = json.dumps(
        {"columns": [c["name"] for c in result.columns], "rows": _jsonable(result.rows)},
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def save_result_parquet(result: QueryResult, path: str | Path) -> dict[str, Any]:
    """Write the query result as Parquet under the research-outputs directory.

    Refuses ``gs://`` and any path inside the local lake backup. Creates parent
    directories. Returns path, sha256, size, and row count.
    """

    import pyarrow as pa
    import pyarrow.parquet as pq

    text = os.fspath(path)
    if text.startswith("gs://") or text.startswith("s3://"):
        raise ResearchQueryError("Research outputs are not written to object storage by default.")
    for forbidden in _LAKE_FORBIDDEN:
        if text.startswith(forbidden):
            raise ResearchQueryError("Refusing to write research output into the data lake.")
    destination = Path(path).expanduser()
    # Paths like gs:// are absolute on some platforms after Path(); check the string first.
    resolved = destination if destination.is_absolute() else (research_output_root() / destination)
    resolved = resolved.resolve()
    lake = Path.home() / ".tradelab" / "lake"
    if lake.exists() and (resolved == lake.resolve() or lake.resolve() in resolved.parents):
        raise ResearchQueryError("Research outputs are not written into the local lake backup.")
    if resolved.suffix.lower() != ".parquet":
        raise ResearchQueryError("Research result files must use a .parquet suffix.")
    resolved.parent.mkdir(parents=True, exist_ok=True)
    if not result.rows:
        table = pa.table({column["name"]: pa.array([], type=pa.null()) for column in result.columns})
    else:
        table = pa.Table.from_pylist(_jsonable(result.rows))
    pq.write_table(table, resolved, compression="zstd")
    digest = hashlib.sha256()
    with resolved.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return {
        "output_ref": str(resolved),
        "output_format": "parquet",
        "output_sha256": digest.hexdigest(),
        "output_size_bytes": resolved.stat().st_size,
        "output_row_count": result.row_count,
        "result_fingerprint_sha256": result_fingerprint(result),
    }


def start_experiment(
    *,
    agent_id: str,
    objective: str,
    hypothesis: str | None = None,
    research_mode: str = "historical",
    prediction_cutoff_time: str | datetime | None = None,
    crosswalk_audit_id: str | None = None,
    tags: Sequence[str] | None = None,
    metadata: Mapping[str, Any] | None = None,
    notes: str | None = None,
) -> dict[str, Any]:
    if research_mode != "historical":
        raise ResearchQueryError("Only historical experiments may be recorded. Pregame and live stay disabled.")
    if not agent_id or not agent_id.strip():
        raise ValueError("agent_id is required.")
    if not objective or not objective.strip():
        raise ValueError("objective is required.")
    cutoff = None
    if prediction_cutoff_time is not None:
        from query.temporal import parse_prediction_time

        cutoff = parse_prediction_time(prediction_cutoff_time)
    connection = _writable_postgres()
    try:
        with connection.cursor(cursor_factory=RealDictCursor) as cursor:
            cursor.execute(
                """
                INSERT INTO raw.research_experiments (
                    agent_id, objective, hypothesis, status, research_mode,
                    prediction_cutoff_time, crosswalk_audit_id, tags, metadata, notes
                )
                VALUES (%s, %s, %s, 'running', %s, %s, %s, %s, %s, %s)
                RETURNING *
                """,
                (
                    agent_id.strip(),
                    objective.strip(),
                    hypothesis,
                    research_mode,
                    cutoff,
                    crosswalk_audit_id,
                    list(tags or []),
                    Json(_jsonable(dict(metadata or {}))),
                    notes,
                ),
            )
            row = dict(cursor.fetchone())
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    finally:
        connection.close()
    return _jsonable(row)


def finish_experiment(
    experiment_id: str | uuid.UUID,
    status: str = "completed",
    *,
    notes: str | None = None,
) -> dict[str, Any]:
    if status not in {"completed", "failed", "incomplete", "abandoned"}:
        raise ValueError("status must be completed, failed, incomplete, or abandoned.")
    connection = _writable_postgres()
    try:
        with connection.cursor(cursor_factory=RealDictCursor) as cursor:
            cursor.execute(
                """
                UPDATE raw.research_experiments
                   SET status = %s,
                       finished_at = now(),
                       notes = COALESCE(%s, notes)
                 WHERE experiment_id = %s
                RETURNING *
                """,
                (status, notes, str(experiment_id)),
            )
            row = cursor.fetchone()
            if row is None:
                raise ResearchQueryError(f"Unknown experiment {experiment_id}.")
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    finally:
        connection.close()
    return _jsonable(dict(row))


def record_step(
    *,
    experiment_id: str | uuid.UUID,
    step_type: str,
    execution_status: str,
    sql_text: str | None = None,
    transformation_ref: str | None = None,
    parameters: Sequence[Any] | None = None,
    dataset_names: Sequence[str] | None = None,
    source_revisions: Mapping[str, Any] | None = None,
    curated_revisions: Mapping[str, Any] | None = None,
    crosswalk_revision: str | None = None,
    prediction_cutoff_time: str | datetime | None = None,
    research_mode_requested: str | None = None,
    validation_results: Mapping[str, Any] | None = None,
    temporal_eligibility: Mapping[str, Any] | None = None,
    runtime_seconds: float | None = None,
    row_count: int | None = None,
    truncated: bool | None = None,
    warnings: Sequence[str] | None = None,
    error_class: str | None = None,
    error_message: str | None = None,
    output_meta: Mapping[str, Any] | None = None,
    result_fingerprint_sha256: str | None = None,
    parent_step_id: str | uuid.UUID | None = None,
) -> dict[str, Any]:
    if step_type not in {"query", "transformation", "evaluation", "other"}:
        raise ValueError("step_type must be query, transformation, evaluation, or other.")
    if execution_status not in {"succeeded", "failed", "rejected", "incomplete"}:
        raise ValueError("execution_status must be succeeded, failed, rejected, or incomplete.")
    sql_hash = None
    if sql_text is not None:
        sql_hash = hashlib.sha256(sql_text.strip().rstrip(";").encode("utf-8")).hexdigest()
    cutoff = None
    if prediction_cutoff_time is not None:
        from query.temporal import parse_prediction_time

        cutoff = parse_prediction_time(prediction_cutoff_time) if not isinstance(prediction_cutoff_time, datetime) else prediction_cutoff_time
    scrubbed_error = scrub(error_message) if error_message else None
    scrubbed_warnings = [scrub(item) for item in (warnings or [])]
    output = dict(output_meta or {})
    connection = _writable_postgres()
    try:
        with connection.cursor(cursor_factory=RealDictCursor) as cursor:
            cursor.execute(
                "SELECT coalesce(max(step_index), 0) + 1 AS next_index FROM raw.research_steps WHERE experiment_id = %s",
                (str(experiment_id),),
            )
            step_index = int(cursor.fetchone()["next_index"])
            cursor.execute(
                """
                INSERT INTO raw.research_steps (
                    experiment_id, step_index, parent_step_id, step_type, execution_status,
                    sql_text, transformation_ref, sql_sha256, parameter_manifest,
                    dataset_names, source_revisions, curated_revisions, crosswalk_revision,
                    prediction_cutoff_time, research_mode_requested, validation_results,
                    temporal_eligibility, runtime_seconds, row_count, truncated, warnings,
                    error_class, error_message, output_ref, output_format, output_sha256,
                    output_size_bytes, output_row_count, result_fingerprint_sha256, finished_at
                )
                VALUES (
                    %s, %s, %s, %s, %s,
                    %s, %s, %s, %s,
                    %s, %s, %s, %s,
                    %s, %s, %s,
                    %s, %s, %s, %s, %s,
                    %s, %s, %s, %s, %s,
                    %s, %s, %s, now()
                )
                RETURNING *
                """,
                (
                    str(experiment_id),
                    step_index,
                    str(parent_step_id) if parent_step_id else None,
                    step_type,
                    execution_status,
                    sql_text,
                    transformation_ref,
                    sql_hash,
                    Json(parameter_manifest(parameters)),
                    list(dataset_names or []),
                    Json(_jsonable(dict(source_revisions or {}))),
                    Json(_jsonable(dict(curated_revisions or {}))),
                    crosswalk_revision,
                    cutoff,
                    research_mode_requested,
                    Json(_jsonable(dict(validation_results or {}))),
                    Json(_jsonable(dict(temporal_eligibility or {}))),
                    runtime_seconds,
                    row_count,
                    truncated,
                    Json(scrubbed_warnings),
                    error_class,
                    scrubbed_error,
                    output.get("output_ref"),
                    output.get("output_format"),
                    output.get("output_sha256"),
                    output.get("output_size_bytes"),
                    output.get("output_row_count"),
                    result_fingerprint_sha256 or output.get("result_fingerprint_sha256"),
                ),
            )
            row = dict(cursor.fetchone())
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    finally:
        connection.close()
    return _jsonable(row)


def record_step_from_query(
    *,
    experiment_id: str | uuid.UUID,
    agent_id: str,
    sql: str,
    params: Sequence[Any],
    step_type: str,
    parent_step_id: str | None,
    research_mode: str | None,
    prediction_time: str | datetime | None,
    result: QueryResult | None,
    execution_status: str,
    output_meta: Mapping[str, Any] | None = None,
    error: BaseException | None = None,
    assessment: Mapping[str, Any] | None = None,
    runtime: float | None = None,
) -> dict[str, Any]:
    del agent_id  # reserved for future attribution; experiment already has agent_id
    if result is not None:
        return record_step(
            experiment_id=experiment_id,
            step_type=step_type,
            execution_status=execution_status,
            sql_text=_strip(sql),
            parameters=params,
            dataset_names=result.provenance.dataset_names,
            source_revisions=result.provenance.source_revisions,
            curated_revisions=result.provenance.curated_revisions,
            crosswalk_revision=result.provenance.crosswalk_revision,
            prediction_cutoff_time=result.provenance.prediction_time or prediction_time,
            research_mode_requested=research_mode,
            validation_results=result.provenance.validation_status,
            temporal_eligibility={"warnings": result.temporal_warnings},
            runtime_seconds=result.execution_seconds,
            row_count=result.row_count,
            truncated=result.truncated,
            warnings=result.provenance.warnings,
            output_meta=output_meta,
            result_fingerprint_sha256=result_fingerprint(result) if result.rows is not None else None,
            parent_step_id=parent_step_id,
        )
    return record_step(
        experiment_id=experiment_id,
        step_type=step_type,
        execution_status=execution_status,
        sql_text=_strip(sql),
        parameters=params,
        prediction_cutoff_time=prediction_time,
        research_mode_requested=research_mode,
        validation_results=dict(assessment or {}),
        runtime_seconds=runtime,
        warnings=[],
        error_class=type(error).__name__ if error else None,
        error_message=str(error) if error else None,
        parent_step_id=parent_step_id,
    )


def get_experiment(experiment_id: str | uuid.UUID) -> dict[str, Any]:
    connection = _writable_postgres()
    connection.set_session(readonly=True, autocommit=True)
    try:
        with connection.cursor(cursor_factory=RealDictCursor) as cursor:
            cursor.execute("SELECT * FROM raw.research_experiments WHERE experiment_id = %s", (str(experiment_id),))
            experiment = cursor.fetchone()
            if experiment is None:
                raise ResearchQueryError(f"Unknown experiment {experiment_id}.")
            cursor.execute(
                """
                SELECT * FROM raw.research_steps
                WHERE experiment_id = %s
                ORDER BY step_index
                """,
                (str(experiment_id),),
            )
            steps = [dict(row) for row in cursor.fetchall()]
    finally:
        connection.close()
    return {"experiment": _jsonable(dict(experiment)), "steps": _jsonable(steps)}


def list_experiments(
    *,
    agent_id: str | None = None,
    status: str | None = None,
    dataset: str | None = None,
    objective_contains: str | None = None,
    limit: int = 100,
) -> list[dict[str, Any]]:
    clauses: list[str] = []
    params: list[Any] = []
    if agent_id:
        clauses.append("e.agent_id = %s")
        params.append(agent_id)
    if status:
        clauses.append("e.status = %s")
        params.append(status)
    if objective_contains:
        clauses.append("e.objective ILIKE %s")
        params.append(f"%{objective_contains}%")
    if dataset:
        clauses.append(
            "EXISTS (SELECT 1 FROM raw.research_steps s WHERE s.experiment_id = e.experiment_id AND %s = ANY(s.dataset_names))"
        )
        params.append(dataset)
    where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
    connection = _writable_postgres()
    connection.set_session(readonly=True, autocommit=True)
    try:
        with connection.cursor(cursor_factory=RealDictCursor) as cursor:
            cursor.execute(
                f"""
                SELECT e.*
                FROM raw.research_experiments e
                {where}
                ORDER BY e.started_at DESC
                LIMIT %s
                """,
                [*params, limit],
            )
            return _jsonable([dict(row) for row in cursor.fetchall()])
    finally:
        connection.close()


def find_steps_by_hash(sql_sha256: str, *, limit: int = 50) -> list[dict[str, Any]]:
    if not re.fullmatch(r"[0-9a-f]{64}", sql_sha256):
        raise ValueError("sql_sha256 must be a 64-character lowercase hex digest.")
    connection = _writable_postgres()
    connection.set_session(readonly=True, autocommit=True)
    try:
        with connection.cursor(cursor_factory=RealDictCursor) as cursor:
            cursor.execute(
                """
                SELECT * FROM raw.research_steps
                WHERE sql_sha256 = %s
                ORDER BY started_at DESC
                LIMIT %s
                """,
                (sql_sha256, limit),
            )
            return _jsonable([dict(row) for row in cursor.fetchall()])
    finally:
        connection.close()


def reproduce(experiment_id: str | uuid.UUID) -> dict[str, Any]:
    """Return everything another agent needs to re-run the experiment and compare checksums.

    Does not execute the SQL. Parameter VALUES are not available (by design).
    """

    payload = get_experiment(experiment_id)
    steps = []
    for step in payload["steps"]:
        steps.append({
            "step_id": step["step_id"],
            "step_index": step["step_index"],
            "step_type": step["step_type"],
            "sql_text": step["sql_text"],
            "sql_sha256": step["sql_sha256"],
            "parameter_manifest": step["parameter_manifest"],
            "dataset_names": step["dataset_names"],
            "source_revisions": step["source_revisions"],
            "curated_revisions": step["curated_revisions"],
            "crosswalk_revision": step["crosswalk_revision"],
            "prediction_cutoff_time": step["prediction_cutoff_time"],
            "research_mode_requested": step["research_mode_requested"],
            "output_sha256": step["output_sha256"],
            "result_fingerprint_sha256": step["result_fingerprint_sha256"],
            "execution_status": step["execution_status"],
        })
    return {
        "experiment_id": payload["experiment"]["experiment_id"],
        "agent_id": payload["experiment"]["agent_id"],
        "objective": payload["experiment"]["objective"],
        "hypothesis": payload["experiment"]["hypothesis"],
        "research_mode": payload["experiment"]["research_mode"],
        "prediction_cutoff_time": payload["experiment"]["prediction_cutoff_time"],
        "crosswalk_audit_id": payload["experiment"]["crosswalk_audit_id"],
        "steps": steps,
        "note": (
            "Re-run each step's sql_text with the listed dataset and crosswalk revisions. "
            "Compare output_sha256 / result_fingerprint_sha256. Parameter values were never stored."
        ),
    }


def _strip(sql: str) -> str:
    text = sql.strip()
    if text.endswith(";"):
        text = text[:-1].rstrip()
    return text
