"""Correctness gates. A failed gate means the numbers cannot be trusted.

These are the only automatic checks. They catch leakage and bookkeeping errors,
not poor performance. Whether a strategy is good enough is a human decision.
"""

from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd

from lab import config
from lab.cohort import Cohort
from lab.contracts import FeatureSpec, GateResult
from lab.datasource import DataSource
from lab.features.registry import get_template, source_datasets_for


def gate_cohort_reconciliation(cohort: Cohort) -> GateResult:
    r = cohort.reconciliation()
    ok = cohort.is_consistent()
    return GateResult(
        name="cohort_reconciliation",
        status="passed" if ok else "failed",
        measured=r,
        detail="Holdout, included, and excluded games add up to the verified total." if ok else "Cohort counts do not add up to the verified total.",
    )


def gate_temporal_eligibility(source: DataSource, specs: list[FeatureSpec], sample_prediction_time: str) -> GateResult:
    datasets = source_datasets_for(specs)
    decision = source.temporal_check(datasets, sample_prediction_time)
    errors = list(decision.get("errors") or [])
    conditional = bool(decision.get("conditional"))
    status = "failed" if errors or decision.get("eligible") is False else "passed"
    detail = "; ".join(errors) if errors else (
        "Eligible with predicates applied in the templates." if conditional else "Eligible."
    )
    return GateResult(
        name="temporal_eligibility",
        status=status,
        measured={"datasets": datasets, "eligible": decision.get("eligible"), "conditional": conditional,
                  "warnings": list(decision.get("warnings") or [])},
        threshold="no errors from validate_temporal_eligibility (historical)",
        detail=detail,
    )


def gate_feature_timestamps(features: pd.DataFrame, cutoffs: pd.Series) -> GateResult:
    """Every feature source timestamp must be earlier than the game's cutoff.

    ``features`` is indexed like ``cutoffs`` (nba_game_id). Rows with no source
    timestamp (no prior data) are not violations.
    """

    violations: dict[str, int] = {}
    checked = 0
    aligned_cutoffs = pd.to_datetime(cutoffs.reindex(features["nba_game_id"]), utc=True).reset_index(drop=True)
    for column in [c for c in features.columns if c.startswith("src_")]:
        stamps = pd.to_datetime(features[column], utc=True).reset_index(drop=True)
        has = stamps.notna()
        checked += int(has.sum())
        late = has & (stamps >= aligned_cutoffs)
        if late.any():
            violations[column] = int(late.sum())
    return GateResult(
        name="feature_timestamps",
        status="failed" if violations else "passed",
        measured={"timestamps_checked": checked, "violations": violations},
        threshold="source_max_ts < cutoff for every row",
        detail=f"{sum(violations.values())} rows use a source at or after the cutoff." if violations else "All source timestamps precede the cutoff.",
    )


def _same(a: float, b: float) -> bool:
    if (a is None or pd.isna(a)) and (b is None or pd.isna(b)):
        return True
    if a is None or b is None or pd.isna(a) or pd.isna(b):
        return False
    return abs(float(a) - float(b)) <= config.RECOMPUTE_TOLERANCE * max(1.0, abs(float(b)))


def gate_point_in_time_recomputation(
    source: DataSource, features: pd.DataFrame, games: pd.DataFrame, specs: list[FeatureSpec], seed: int,
    sample_size: int = config.RECOMPUTE_SAMPLE_GAMES,
) -> GateResult:
    """Recompute features for a seeded sample with independent pandas code and compare.

    ``games`` needs nba_game_id, home_team_id, away_team_id, cutoff_utc, game_date.
    """

    ids = sorted(features["nba_game_id"])
    rng = np.random.RandomState(seed)
    chosen = sorted(rng.choice(ids, size=min(sample_size, len(ids)), replace=False).tolist())
    earliest = (pd.to_datetime(games["game_date"]).min() - pd.Timedelta(days=500)).strftime("%Y-%m-%d")
    frames = source.recompute_inputs(chosen, earliest)
    games_by_id = games.set_index("nba_game_id", drop=False)
    wide = features.set_index("nba_game_id")
    mismatches: list[dict[str, Any]] = []
    compared = 0
    for gid in chosen:
        game = games_by_id.loc[gid]
        for spec in specs:
            template = get_template(spec.template)
            params = template.resolved_params(spec.params)
            for side in ("home", "away"):
                expected = template.recompute(frames, game, side, params)
                for column, value in expected.items():
                    actual = wide.loc[gid].get(f"{side}_{column}")
                    compared += 1
                    if not _same(actual, value):
                        mismatches.append({"game": gid, "side": side, "feature": column, "batch": None if pd.isna(actual) else float(actual),
                                           "recomputed": None if pd.isna(value) else float(value)})
    return GateResult(
        name="point_in_time_recomputation",
        status="failed" if mismatches else "passed",
        measured={"games_sampled": len(chosen), "values_compared": compared, "mismatches": len(mismatches), "examples": mismatches[:5]},
        threshold=f"identical within {config.RECOMPUTE_TOLERANCE}",
        detail=f"{len(mismatches)} feature values differ from an independent recomputation." if mismatches else "Batch features match independent recomputation.",
    )


def gate_holdout_isolation(holdout_ids: frozenset[str], holdout_start: str, frames: dict[str, pd.DataFrame]) -> GateResult:
    """No holdout game, and no game on or after the boundary, may appear in any modeling frame."""

    leaked: dict[str, int] = {}
    boundary = pd.Timestamp(holdout_start)
    for name, frame in frames.items():
        in_ids = int(frame["nba_game_id"].isin(holdout_ids).sum())
        late = int((pd.to_datetime(frame["game_date"]) >= boundary).sum()) if "game_date" in frame.columns else 0
        if in_ids or late:
            leaked[name] = max(in_ids, late)
    return GateResult(
        name="holdout_isolation",
        status="failed" if leaked else "passed",
        measured={"frames_checked": sorted(frames), "leaked": leaked, "holdout_games": len(holdout_ids)},
        threshold="zero holdout games in training or evaluation frames",
        detail=f"Holdout games found in: {sorted(leaked)}." if leaked else "No holdout game reached training or evaluation.",
    )
