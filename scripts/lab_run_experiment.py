#!/usr/bin/env python3
"""Run a lab experiment from a spec file, or record your decision on a run.

    python3 scripts/lab_run_experiment.py run lab/specs/pilot_moneyline_2h.json
    python3 scripts/lab_run_experiment.py run lab/specs/pilot_moneyline_2h.json --dry-run
    python3 scripts/lab_run_experiment.py decide <run_id> rejected --by michael --note "No edge."

Run from ``tradelab-ai``. Historical research only. Pass or fail on performance
is your decision; the run only applies correctness gates.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from lab import config, store  # noqa: E402
from lab.contracts import load_spec, run_hash  # noqa: E402
from lab.runner import DECISIONS, record_decision, run_experiment  # noqa: E402


def _fmt(value, digits: int = 4) -> str:
    return "n/a" if value is None else f"{value:.{digits}f}"


def print_summary(report: dict) -> None:
    cohort = report["cohort"]
    print(f"\nCohort: {cohort['total_verified']} verified | holdout {cohort['holdout']} (from {cohort['holdout_start']}) | "
          f"included {cohort['dev_included']} | excluded {cohort['dev_excluded']}")
    for reason, count in cohort["exclusions"].items():
        print(f"  excluded {count:4d}  {reason}")
    print("  games kept by price-age limit (minutes):", cohort["games_kept_by_price_age_limit_minutes"])
    print("\nCorrectness gates:")
    for gate in report["gates"]:
        print(f"  [{gate['status']:>14}] {gate['name']}: {gate['detail']}")
    if "models" not in report:
        print("\n" + report.get("verdict_note", "No model results."))
        return
    base = report["baselines"]
    print(f"\nEvaluation games: {report['evaluation_games']} over {len(report['folds'])} walk-forward folds | trials: {report['trial_count']}")
    print(f"Market    log loss {_fmt(base['market']['log_loss'])}  brier {_fmt(base['market']['brier'])}  ece {_fmt(base['market'].get('ece'))}")
    if "closing_line_benchmark_only" in base:
        cl = base["closing_line_benchmark_only"]
        print(f"Closing line (benchmark only, {cl['games']} games) log loss {_fmt(cl['log_loss'])} vs market there {_fmt(cl['market_on_same_games']['log_loss'])}")
    for name, model in report["models"].items():
        v = model["versus_market"]
        lo, hi = v["log_loss_difference_ci95"]
        print(f"\n{name}: log loss {_fmt(model['metrics']['log_loss'])}  vs market {v['log_loss_difference']:+.4f} "
              f"[{lo:+.4f}, {hi:+.4f}] (negative = better than market)")
        print("  tier      bets  win%  avg price   profit      ROI   ROI 95% interval")
        for tier in ("high", "medium", "low", "all_bets"):
            t = model["tiers"][tier]
            if not t["bets"]:
                print(f"  {tier:8s}     0")
                continue
            print(f"  {tier:8s} {t['bets']:5d} {t['win_rate'] * 100:5.1f} {t['average_price_paid']:10.3f} {t['profit']:10,.0f} "
                  f"{t['roi'] * 100:7.1f}%   [{t['roi_ci95'][0] * 100:+.1f}%, {t['roi_ci95'][1] * 100:+.1f}%]")
        print(f"  tiers ordered high > medium > low by ROI: {model['tiers']['tier_order_holds']}")
    print("\nSimulated stakes, no fees or slippage. Win rate is not skill; ROI versus the price paid is. "
          "You decide whether this passes: use the 'decide' command.")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    run = sub.add_parser("run", help="Run an experiment spec")
    run.add_argument("spec", type=Path)
    run.add_argument("--dry-run", action="store_true", help="Validate the spec and show cohort counts only")
    run.add_argument("--force", action="store_true", help="Rerun even if a completed run with this spec exists")
    run.add_argument("--json", action="store_true", help="Print the full report as JSON")
    decide = sub.add_parser("decide", help="Record your decision on a finished run")
    decide.add_argument("run_id")
    decide.add_argument("decision", choices=DECISIONS)
    decide.add_argument("--by", required=True, dest="decided_by")
    decide.add_argument("--note")
    imp = sub.add_parser("import-local", help="Store a finished local run in lab.* (for runs made before migration 007)")
    imp.add_argument("spec", type=Path)
    finding = sub.add_parser("finding", help="Record a finding and close the strategy")
    finding.add_argument("spec", type=Path)
    finding.add_argument("outcome", choices=store.FINDING_OUTCOMES)
    finding.add_argument("--lesson", required=True)
    finding.add_argument("--by", required=True, dest="actor")
    finding.add_argument("--tag", action="append", default=[])
    args = parser.parse_args()

    if args.command in {"import-local", "finding"}:
        strategy, experiment = load_spec(args.spec)
        pointer = config.lab_output_root() / "by_spec" / f"{run_hash(strategy, experiment)}.json"
        if not pointer.exists():
            print(f"No completed local run for {args.spec}.")
            return 1
        saved = json.loads(pointer.read_text(encoding="utf-8"))
        if args.command == "import-local":
            stored = store.import_local_run(strategy, experiment, Path(saved["artifact_root"]))
            print(f"run {saved['run_id']}: {'imported' if stored else 'already in lab.model_runs'}")
        else:
            finding_id = store.record_finding(strategy, args.outcome, args.lesson, actor=args.actor,
                                              tags=args.tag, run_ids=[saved["run_id"]])
            print(f"finding {finding_id} recorded; strategy closed as {args.outcome}")
        return 0

    if args.command == "decide":
        print(json.dumps(record_decision(args.run_id, args.decision, args.decided_by, args.note), indent=2))
        return 0

    strategy, experiment = load_spec(args.spec)
    record = run_experiment(strategy, experiment, dry_run=args.dry_run, force=args.force)
    print(f"run_id: {record.run_id}\nstatus: {record.status}\n{record.message}")
    if record.artifact_root:
        print(f"artifacts: {record.artifact_root}")
    if record.report:
        if args.json:
            print(json.dumps(record.report, indent=2, default=str))
        elif record.report.get("cohort"):
            print_summary(record.report)
    return 0 if record.status in {"completed", "reused", "dry_run"} else 1


if __name__ == "__main__":
    raise SystemExit(main())
