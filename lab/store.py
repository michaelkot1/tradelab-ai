"""Persistence for lab runs.

Writes go to the ``lab`` schema (migration 007) when it has been applied. When
it has not, everything still works from local files and ``persisted`` is False.
Result rows, model binaries, and credentials are never written to PostgreSQL.
"""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from psycopg2.extras import Json, RealDictCursor

from lab.contracts import ExperimentSpec, StrategySpec, run_hash as compute_run_hash


def _json(value: Any) -> Json:
    return Json(value, dumps=lambda o: json.dumps(o, default=str))


def _connection(readonly: bool = False):
    from query.provenance_store import _writable_postgres

    connection = _writable_postgres()
    if readonly:
        connection.rollback()
        connection.set_session(readonly=True, autocommit=True)
    return connection


def schema_available() -> bool:
    try:
        connection = _connection(readonly=True)
    except Exception:
        return False
    try:
        with connection.cursor() as cursor:
            cursor.execute("SELECT to_regclass('lab.model_runs') IS NOT NULL AND to_regclass('lab.evaluations') IS NOT NULL")
            return bool(cursor.fetchone()[0])
    except Exception:
        return False
    finally:
        connection.close()


def find_completed_run(run_hash: str) -> dict[str, Any] | None:
    connection = _connection(readonly=True)
    try:
        with connection.cursor(cursor_factory=RealDictCursor) as cursor:
            cursor.execute(
                "SELECT run_id::text, status, artifact_root, finished_at FROM lab.model_runs WHERE run_hash = %s AND status = 'completed'",
                (run_hash,),
            )
            row = cursor.fetchone()
            return dict(row) if row else None
    finally:
        connection.close()


def _ensure_strategy(cursor, strategy: StrategySpec) -> str:
    cursor.execute("SELECT strategy_spec_id::text, strategy_id::text FROM lab.strategy_specs WHERE spec_hash = %s", (strategy.spec_hash,))
    row = cursor.fetchone()
    if row:
        return row[0]
    cursor.execute("INSERT INTO lab.strategies (title, stage) VALUES (%s, 'experimenting') RETURNING strategy_id::text", (strategy.title,))
    strategy_id = cursor.fetchone()[0]
    cursor.execute(
        "INSERT INTO lab.strategy_specs (strategy_id, spec_hash, spec) VALUES (%s, %s, %s) RETURNING strategy_spec_id::text",
        (strategy_id, strategy.spec_hash, _json(strategy.model_dump(mode="json"))),
    )
    spec_id = cursor.fetchone()[0]
    cursor.execute(
        "INSERT INTO lab.stage_transitions (strategy_id, from_stage, to_stage, actor, reason) VALUES (%s, 'proposed', 'experimenting', 'lab-runner', 'Strategy spec registered.')",
        (strategy_id,),
    )
    return spec_id


def persist_run(
    *,
    strategy: StrategySpec,
    experiment: ExperimentSpec,
    run_id: str,
    status: str,
    report: dict[str, Any],
    gates: list[dict[str, Any]],
    manifest: list[dict[str, Any]],
    artifact_root: str | None,
    research_experiment_id: str | None,
    started_at: datetime,
    finished_at: datetime,
    error_class: str | None = None,
    error_message: str | None = None,
) -> None:
    """Insert specs, the run, its evaluation, and events in one transaction."""

    connection = _connection()
    try:
        with connection.cursor() as cursor:
            strategy_spec_id = _ensure_strategy(cursor, strategy)
            cursor.execute(
                """
                INSERT INTO lab.experiment_specs (strategy_spec_id, spec_hash, spec, trial_count)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (strategy_spec_id, spec_hash) DO UPDATE SET spec_hash = EXCLUDED.spec_hash
                RETURNING experiment_spec_id::text
                """,
                (strategy_spec_id, experiment.spec_hash, _json(experiment.model_dump(mode="json")), experiment.trial_count),
            )
            experiment_spec_id = cursor.fetchone()[0]
            cursor.execute(
                """
                INSERT INTO lab.model_runs (run_id, experiment_spec_id, run_hash, research_experiment_id, status, metrics,
                                            trial_count, artifact_root, artifact_manifest, error_class, error_message,
                                            started_at, finished_at)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    run_id, experiment_spec_id, compute_run_hash(strategy, experiment), research_experiment_id, status,
                    _json({"baselines": report.get("baselines"), "models": {
                        name: m.get("metrics") for name, m in (report.get("models") or {}).items()}}),
                    experiment.trial_count, artifact_root, _json(manifest), error_class, error_message, started_at, finished_at,
                ),
            )
            tiers = {name: m.get("tiers") for name, m in (report.get("models") or {}).items()}
            cursor.execute(
                """
                INSERT INTO lab.evaluations (run_id, gate_results, gates_passed, tier_results, report_ref)
                VALUES (%s, %s, %s, %s, %s)
                """,
                (run_id, _json(gates), not any(g.get("status") == "failed" for g in gates), _json(tiers),
                 f"{artifact_root}/report.json" if artifact_root else None),
            )
            cursor.execute(
                "INSERT INTO lab.run_events (run_id, event_type, payload) VALUES (%s, %s, %s)",
                (run_id, f"run_{status}", _json({"run_hash": compute_run_hash(strategy, experiment), "gates": [g["name"] for g in gates]})),
            )
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    finally:
        connection.close()


def record_decision_in_db(run_id: str, decision: str, decided_by: str, note: str | None) -> bool:
    """Store the human decision. Returns False when the lab schema is absent."""

    if decision not in {"approved", "rejected", "needs_more_work"}:
        raise ValueError("decision must be approved, rejected, or needs_more_work.")
    if not decided_by.strip():
        raise ValueError("decided_by is required.")
    if not schema_available():
        return False
    connection = _connection()
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                UPDATE lab.evaluations
                   SET human_decision = %s, decided_by = %s, decided_at = now(), decision_note = %s
                 WHERE run_id = %s
                """,
                (decision, decided_by.strip(), note, run_id),
            )
            if cursor.rowcount != 1:
                raise ValueError(f"No evaluation recorded for run {run_id}.")
            cursor.execute(
                "INSERT INTO lab.run_events (run_id, event_type, payload) VALUES (%s, 'human_decision', %s)",
                (run_id, _json({"decision": decision, "decided_by": decided_by.strip()})),
            )
        connection.commit()
        return True
    except Exception:
        connection.rollback()
        raise
    finally:
        connection.close()


def new_run_id() -> str:
    return str(uuid.uuid4())


FINDING_OUTCOMES = ("worked", "failed", "infeasible", "inconclusive_budget", "inconclusive_data", "inconclusive_power")


def import_local_run(strategy: StrategySpec, experiment: ExperimentSpec, run_dir: Path) -> bool:
    """Persist a run that finished before the lab schema existed. Returns False if already stored."""

    report_path = run_dir / "report.json"
    report = json.loads(report_path.read_text(encoding="utf-8"))
    if report.get("run_hash") != compute_run_hash(strategy, experiment):
        raise ValueError(f"{run_dir} was produced by different specs.")
    run_id = report["run_id"]
    connection = _connection(readonly=True)
    try:
        with connection.cursor() as cursor:
            cursor.execute("SELECT 1 FROM lab.model_runs WHERE run_id = %s", (run_id,))
            if cursor.fetchone():
                return False
    finally:
        connection.close()
    gates = report["gates"]
    status = "gate_failed" if any(g.get("status") == "failed" for g in gates) else "completed"
    import hashlib

    manifest = list(report.get("artifacts") or []) + [{
        "path": "report.json", "sha256": hashlib.sha256(report_path.read_bytes()).hexdigest(),
        "bytes": report_path.stat().st_size,
    }]
    mtimes = [f.stat().st_mtime for f in run_dir.rglob("*") if f.is_file()]
    persist_run(
        strategy=strategy, experiment=experiment, run_id=run_id, status=status, report=report, gates=gates,
        manifest=manifest, artifact_root=str(run_dir), research_experiment_id=report.get("research_experiment_id"),
        started_at=datetime.fromtimestamp(min(mtimes), timezone.utc),
        finished_at=datetime.fromtimestamp(max(mtimes), timezone.utc),
    )
    return True


def record_finding(
    strategy: StrategySpec,
    outcome: str,
    lesson: str,
    *,
    actor: str,
    tags: list[str] | None = None,
    run_ids: list[str] | None = None,
) -> str:
    """Write a finding, close the strategy with that outcome, and log the transition."""

    if outcome not in FINDING_OUTCOMES:
        raise ValueError(f"outcome must be one of {', '.join(FINDING_OUTCOMES)}.")
    if not lesson.strip():
        raise ValueError("lesson is required.")
    if not actor.strip():
        raise ValueError("actor is required.")
    connection = _connection()
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT s.strategy_id::text, s.stage FROM lab.strategy_specs ss JOIN lab.strategies s USING (strategy_id) "
                "WHERE ss.spec_hash = %s",
                (strategy.spec_hash,),
            )
            row = cursor.fetchone()
            if row is None:
                raise ValueError("No stored strategy for this spec. Import or run it first.")
            strategy_id, stage = row
            cursor.execute(
                "INSERT INTO lab.findings (strategy_id, outcome, lesson, tags, run_ids) VALUES (%s, %s, %s, %s, %s::uuid[]) "
                "RETURNING finding_id::text",
                (strategy_id, outcome, lesson.strip(), tags or [], run_ids or []),
            )
            finding_id = cursor.fetchone()[0]
            cursor.execute(
                "UPDATE lab.strategies SET outcome = %s, stage = 'closed', updated_at = now() WHERE strategy_id = %s",
                (outcome, strategy_id),
            )
            cursor.execute(
                "INSERT INTO lab.stage_transitions (strategy_id, from_stage, to_stage, actor, reason) VALUES (%s, %s, 'closed', %s, %s)",
                (strategy_id, stage, actor.strip(), f"Finding recorded: {outcome}."),
            )
        connection.commit()
        return finding_id
    except Exception:
        connection.rollback()
        raise
    finally:
        connection.close()
