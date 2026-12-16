"""run_experiment: the single entry point agent tools will call.

Wraps :func:`lab.pipeline.run_pipeline` with provenance (``raw.research_experiments``),
checksummed artifacts, optional ``lab.*`` persistence, and idempotent reruns by
spec hash. Artifacts go under the research output root, never the data lake.
"""

from __future__ import annotations

import hashlib
import json
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import joblib
import pandas as pd

from lab import config, store
from lab.contracts import ExperimentSpec, RunRecord, StrategySpec, run_hash as compute_run_hash
from lab.datasource import DataSource
from lab.pipeline import PipelineResult, run_pipeline

DECISIONS = ("approved", "rejected", "needs_more_work")


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _scrub(text: str) -> str:
    from query.provenance_store import _SECRET_RE

    return _SECRET_RE.sub("[redacted]", text)[:2000]


def _by_spec_path(root: Path, run_hash: str) -> Path:
    return root / "by_spec" / f"{run_hash}.json"


def _write_artifacts(result: PipelineResult, run_dir: Path) -> list[dict[str, Any]]:
    run_dir.mkdir(parents=True, exist_ok=True)
    files: list[Path] = []

    def parquet(frame: pd.DataFrame | None, name: str) -> None:
        if frame is not None and len(frame):
            path = run_dir / name
            frame.to_parquet(path, index=False)
            files.append(path)

    parquet(result.cohort.frame.drop(columns=["outcomes"], errors="ignore"), "cohort.parquet")
    parquet(result.features, "features.parquet")
    parquet(result.oof, "oof_predictions.parquet")
    for name, bets in result.bets.items():
        parquet(bets, f"bets_{name}.parquet")
    if result.final_models:
        (run_dir / "models").mkdir(exist_ok=True)
        for name, (estimator, chosen) in result.final_models.items():
            path = run_dir / "models" / f"{name}.joblib"
            joblib.dump({"estimator": estimator, "hyperparameters": chosen}, path)
            files.append(path)
    report_path = run_dir / "report.json"
    report_path.write_text(json.dumps(result.report, indent=2, sort_keys=True, default=str), encoding="utf-8")
    files.append(report_path)
    return [
        {"path": str(p.relative_to(run_dir)), "sha256": _sha256(p), "bytes": p.stat().st_size}
        for p in sorted(files)
    ]


def run_experiment(
    strategy: StrategySpec,
    experiment: ExperimentSpec,
    *,
    source: DataSource | None = None,
    dry_run: bool = False,
    force: bool = False,
    use_provenance: bool = True,
    persist: bool = True,
    holdout_unlock: str | None = None,
) -> RunRecord:
    """Run one experiment end to end.

    ``source`` defaults to a ``ResearchSession`` over GCS and PostgreSQL. A
    completed run with the same spec hash is returned unchanged unless ``force``.
    """

    if holdout_unlock is not None:
        raise ValueError("Holdout unlock is not available in Phase 0.")
    run_hash = compute_run_hash(strategy, experiment)
    root = config.lab_output_root()

    if not dry_run and not force:
        pointer = _by_spec_path(root, run_hash)
        if pointer.exists():
            saved = json.loads(pointer.read_text(encoding="utf-8"))
            report_path = Path(saved["artifact_root"]) / "report.json"
            if report_path.exists():
                report = json.loads(report_path.read_text(encoding="utf-8"))
                return RunRecord(run_id=saved["run_id"], run_hash=run_hash, status="reused", artifact_root=saved["artifact_root"],
                                 gates_passed=True, human_decision=_local_decision(Path(saved["artifact_root"])),
                                 message="A completed run with this spec hash already exists.", report=report)

    run_id = store.new_run_id()
    run_dir = root / run_id
    started = datetime.now(timezone.utc)
    experiment_id: str | None = None

    if use_provenance and not dry_run:
        from query.provenance_store import start_experiment

        experiment_id = start_experiment(
            agent_id=config.AGENT_ID,
            objective=strategy.title,
            hypothesis=strategy.hypothesis,
            tags=["lab", "phase0"],
            metadata={"run_id": run_id, "run_hash": run_hash, "strategy_spec_hash": strategy.spec_hash,
                      "experiment_spec_hash": experiment.spec_hash, "experiment_name": experiment.name},
        )["experiment_id"]

    session = None
    try:
        if source is None:
            from lab.datasource import SessionDataSource
            from query.session import ResearchSession

            session = ResearchSession(
                storage="gcs", agent_id=config.AGENT_ID, experiment_id=experiment_id,
                record_provenance=experiment_id is not None,
            )
            source = SessionDataSource(session)
        result = run_pipeline(source, strategy, experiment, dry_run=dry_run)
    except Exception as exc:
        message = _scrub(f"{type(exc).__name__}: {exc}")
        _finish_provenance(experiment_id, "failed", message)
        return RunRecord(run_id=run_id, run_hash=run_hash, status="failed", experiment_id=experiment_id, message=message)
    finally:
        if session is not None:
            session.close()

    if result.status == "dry_run":
        return RunRecord(run_id=run_id, run_hash=run_hash, status="dry_run", gates_passed=result.gates_passed,
                         message="Dry run: cohort only. Nothing was written.", report=result.report)

    manifest = _write_artifacts(result, run_dir)
    result.report.update(run_id=run_id, artifact_root=str(run_dir), artifacts=manifest, research_experiment_id=experiment_id)
    (run_dir / "report.json").write_text(json.dumps(result.report, indent=2, sort_keys=True, default=str), encoding="utf-8")
    manifest = [m for m in manifest if m["path"] != "report.json"] + [
        {"path": "report.json", "sha256": _sha256(run_dir / "report.json"), "bytes": (run_dir / "report.json").stat().st_size}
    ]
    finished = datetime.now(timezone.utc)
    status = "completed" if result.status == "completed" else "gate_failed"
    gates = result.report["gates"]

    if status == "completed":
        pointer = _by_spec_path(root, run_hash)
        pointer.parent.mkdir(parents=True, exist_ok=True)
        pointer.write_text(json.dumps({"run_id": run_id, "artifact_root": str(run_dir)}), encoding="utf-8")

    persisted = False
    note = ""
    if persist:
        if store.schema_available():
            store.persist_run(
                strategy=strategy, experiment=experiment, run_id=run_id, status=status, report=result.report, gates=gates,
                manifest=manifest, artifact_root=str(run_dir), research_experiment_id=experiment_id,
                started_at=started, finished_at=finished,
            )
            persisted = True
        else:
            note = " The lab schema (migration 007) is not applied, so results are in local files only."
    _finish_provenance(
        experiment_id, "completed" if status == "completed" else "failed",
        f"lab run {run_id}: {status}. Gates: " + ", ".join(f"{g['name']}={g['status']}" for g in gates),
    )
    return RunRecord(
        run_id=run_id, run_hash=run_hash, status=status, experiment_id=experiment_id, artifact_root=str(run_dir),
        gates_passed=result.gates_passed, persisted_to_lab_schema=persisted,
        message=("Completed." if status == "completed" else "A correctness gate failed; no performance numbers are offered.") + note,
        report=result.report,
    )


def _finish_provenance(experiment_id: str | None, status: str, notes: str) -> None:
    if experiment_id is None:
        return
    from query.provenance_store import finish_experiment

    finish_experiment(experiment_id, status, notes=notes)


def _local_decision(run_dir: Path) -> str:
    path = run_dir / "decision.json"
    if path.exists():
        return json.loads(path.read_text(encoding="utf-8")).get("decision", "pending")
    return "pending"


def record_decision(run_id: str, decision: str, decided_by: str, note: str | None = None, *, root: Path | None = None) -> dict[str, Any]:
    """Record the person's verdict on a run. Written locally and, when available, to lab.evaluations."""

    if decision not in DECISIONS:
        raise ValueError(f"decision must be one of {DECISIONS}.")
    if not decided_by or not decided_by.strip():
        raise ValueError("decided_by is required.")
    uuid.UUID(run_id)  # reject anything that is not a run id before building a path
    run_dir = (root or config.lab_output_root()) / run_id
    if not (run_dir / "report.json").exists():
        raise ValueError(f"No local report for run {run_id}.")
    payload = {"run_id": run_id, "decision": decision, "decided_by": decided_by.strip(), "note": note,
               "decided_at": datetime.now(timezone.utc).isoformat()}
    (run_dir / "decision.json").write_text(json.dumps(payload, indent=2), encoding="utf-8")
    payload["recorded_in_lab_schema"] = store.record_decision_in_db(run_id, decision, decided_by, note)
    return payload
