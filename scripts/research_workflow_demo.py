"""End-to-end historical research workflow demonstration.

Run from ``tradelab-ai`` with gcloud on PATH::

    PATH="$PATH:$HOME/google-cloud-sdk/bin" python3 scripts/research_workflow_demo.py

This is a small retrospective example: verified-game scheduled start joined to a
few hourly price observations. It is not a pregame or live study and not a
trading strategy. Outputs go under ``~/.tradelab/research-outputs``.
"""

from __future__ import annotations

import json
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from query.provenance_store import (
    finish_experiment,
    get_experiment,
    reproduce,
    research_output_root,
    start_experiment,
)
from query.research import ResearchCatalog, ResearchModeError
from query.session import ResearchSession
from query.validation import validate_crosswalk, validate_schedule

# Opening night 2024-25: NYK at BOS, verified mapping. Retrospective join only.
DEMO_SQL = """
SELECT
    v.nba_game_id,
    v.nba_game_date,
    v.nba_scheduled_start_utc,
    v.polymarket_event_id,
    m.condition_id,
    m.market_type,
    p.timestamp_utc AS market_timestamp_utc,
    p.price,
    p.fidelity,
    'retrospective_join' AS example_kind
FROM crosswalk.verified_games AS v
JOIN polymarket.markets AS m
  ON m.event_id = v.polymarket_event_id
 AND m.market_type = 'moneyline'
JOIN polymarket.prices AS p
  ON p.condition_id = m.condition_id
 AND p.source_season = '2024-25'
 AND p.observation_month = '2024-10'
 AND p.fidelity = 'hourly'
WHERE v.nba_game_id = '0022400061'
  AND CAST(p.timestamp_utc AS TIMESTAMPTZ) < CAST(v.nba_scheduled_start_utc AS TIMESTAMPTZ)
ORDER BY p.timestamp_utc DESC
LIMIT 5
"""


def main() -> int:
    research = ResearchCatalog(storage="gcs")
    print("1. Discover datasets")
    datasets = research.list_datasets()
    nba = [d for d in datasets if d.provider and "nba" in d.name and d.kind == "physical"]
    poly = [d for d in datasets if d.name.startswith("polymarket.")]
    print(f"   physical NBA={len(nba)} polymarket={len(poly)} total_listed={len(datasets)}")
    approved = [d for d in nba if d.historically_research_approved and d.validated]
    print(f"   historically approved+validated NBA physical={len(approved)}")

    print("2. Inspect definitions")
    schedule = research.describe_dataset("nba.schedule")
    start_col = next(c for c in schedule.columns if c["column_name"] == "start_time")
    print(f"   start_time status={start_col.get('definition_status')} unit={start_col.get('unit')} role={start_col.get('timestamp_role')}")
    print(f"   definition: {start_col['definition'][:120]}...")

    print("3. Temporal restrictions")
    rules = research.get_temporal_rules("nba.schedule")
    print(f"   pregame_research_approved={rules['pregame_research_approved']} live={rules['live_research_approved']}")
    print(f"   historical authorized={rules['authorization']['historical']['authorized']}")
    eligibility = research.validate_temporal_eligibility(
        ["nba.schedule", "polymarket.prices"],
        prediction_time="2024-10-22T23:30:00Z",
        research_mode="historical",
    )
    print(f"   eligibility eligible={eligibility['eligible']} conditional={eligibility.get('conditional')}")

    print("4-7. Session query + provenance")
    experiment = start_experiment(
        agent_id="research_workflow_demo",
        objective="Join verified opening-night scheduled start to a few pre-tip hourly prices (retrospective).",
        hypothesis="Verified mapping 0022400061 joins to Polymarket moneyline prices before scheduled tip.",
        crosswalk_audit_id=research.crosswalk_audit_id,
        tags=["demo", "historical", "verified_only"],
    )
    output_path = research_output_root() / "demo" / f"{experiment['experiment_id']}.parquet"
    timings: dict[str, float] = {}
    with ResearchSession(
        storage="gcs",
        agent_id="research_workflow_demo",
        experiment_id=experiment["experiment_id"],
        record_provenance=True,
        snapshot=research._snapshot(),
    ) as session:
        t0 = time.perf_counter()
        try:
            session.query("SELECT 1 AS ok FROM pg.raw.dataset_definitions LIMIT 1", research_mode="historical")
        except Exception:
            # Some guards may not allow pg.raw directly; use catalog relation.
            session.query(
                "SELECT nba_game_id FROM crosswalk.verified_games WHERE nba_game_id = '0022400061' LIMIT 1",
                research_mode="historical",
            )
        timings["postgres_only_first"] = round(time.perf_counter() - t0, 3)
        t0 = time.perf_counter()
        session.query(
            "SELECT nba_game_id FROM crosswalk.verified_games WHERE nba_game_id = '0022400061' LIMIT 1",
            research_mode="historical",
        )
        timings["postgres_only_second"] = round(time.perf_counter() - t0, 3)
        t0 = time.perf_counter()
        result = session.query(
            DEMO_SQL,
            research_mode="historical",
            prediction_time="2024-10-22T23:30:00Z",
            save_output=output_path,
        )
        timings["lake_first"] = round(time.perf_counter() - t0, 3)
        timings.update(session.setup_timings)
        t0 = time.perf_counter()
        result2 = session.query(DEMO_SQL, research_mode="historical", prediction_time="2024-10-22T23:30:00Z")
        timings["lake_second"] = round(time.perf_counter() - t0, 3)
        assert result.row_count == result2.row_count
        print(f"   rows={result.row_count} truncated={result.truncated}")
        print(f"   warnings={result.temporal_warnings[:3]}")
        print(f"   datasets={result.provenance.dataset_names}")
        for mode in ("pregame", "live"):
            try:
                session.query("SELECT 1", research_mode=mode)
                raise SystemExit(f"{mode} should have been refused")
            except ResearchModeError as exc:
                print(f"   {mode} refused: {exc}")
    finish_experiment(experiment["experiment_id"], "completed")

    print("5. Verified mappings only")
    mappings = research.get_game_mappings("verified", nba_game_id="0022400061")
    print(
        f"   rows={mappings.row_count} one_to_one={mappings.one_to_one} "
        f"identity={mappings.identity_confidence} tip_off={mappings.actual_tip_off_available}"
    )

    print("8. Retrieve and reproduce")
    history = get_experiment(experiment["experiment_id"])
    plan = reproduce(experiment["experiment_id"])
    print(f"   steps={len(history['steps'])} statuses={[s['execution_status'] for s in history['steps']]}")
    print(f"   reproduce steps with sql={sum(1 for s in plan['steps'] if s['sql_text'])}")

    print("Validation still passes")
    schedule_result = validate_schedule("local")
    crosswalk_result = validate_crosswalk()
    print(
        f"   schedule mismatches={schedule_result['summary']['mismatches']} "
        f"crosswalk_pass={crosswalk_result['summary']['passed']}"
    )

    report = {
        "timings": timings,
        "experiment_id": experiment["experiment_id"],
        "output": str(output_path),
        "row_count": result.row_count,
        "provenance_steps": len(history["steps"]),
        "schedule_mismatches": schedule_result["summary"]["mismatches"],
        "crosswalk_verified": crosswalk_result["summary"]["verified_rows"],
    }
    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
