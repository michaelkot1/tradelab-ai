"""The deterministic experiment pipeline. No database writes, no LLM.

cohort -> point-in-time features -> correctness gates -> walk-forward models ->
metrics, calibration, and confidence tiers. Returns a report for a person to
read. ``lab.runner`` wraps this with provenance, artifacts, and persistence.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

import numpy as np
import pandas as pd

from lab import config, evaluation
from lab.cohort import Cohort, build_cohort
from lab.contracts import ExperimentSpec, GateResult, StrategySpec, run_hash
from lab.datasource import DataSource, dev_cohort_where
from lab.features.registry import (
    assemble_features,
    clean_model_inputs,
    get_template,
    model_feature_columns,
    validate_feature_specs,
)
from lab.gates import (
    gate_cohort_reconciliation,
    gate_feature_timestamps,
    gate_holdout_isolation,
    gate_point_in_time_recomputation,
    gate_temporal_eligibility,
)
from lab.models import fit_and_predict, fit_final
from lab.splits import walk_forward_folds


@dataclass
class PipelineResult:
    status: str  # completed | gate_failed | dry_run
    report: dict[str, Any]
    gates: list[GateResult]
    cohort: Cohort
    features: pd.DataFrame | None = None
    oof: pd.DataFrame | None = None
    bets: dict[str, pd.DataFrame] = field(default_factory=dict)
    final_models: dict[str, Any] = field(default_factory=dict)

    @property
    def gates_passed(self) -> bool:
        return not any(g.failed for g in self.gates)


def _cohort_section(cohort: Cohort) -> dict[str, Any]:
    return {
        **cohort.reconciliation(),
        "holdout_start": cohort.holdout_start,
        "exclusions": cohort.exclusions,
        "games_kept_by_price_age_limit_minutes": {str(k): v for k, v in cohort.staleness_sensitivity.items()},
        "max_price_age_minutes": cohort.max_price_age_minutes,
    }


def build_features(source: DataSource, cohort: Cohort, strategy: StrategySpec, experiment: ExperimentSpec) -> pd.DataFrame:
    where = dev_cohort_where(cohort.holdout_start)
    long_frames: dict[str, pd.DataFrame] = {}
    for spec in experiment.features:
        template = get_template(spec.template)
        sql = template.render(cohort_where=where, offset_minutes=strategy.prediction_offset_minutes, params=spec.params)
        frame = source.feature_rows(sql)
        if frame.duplicated(["nba_game_id", "side"]).any():
            raise ValueError(f"Template {spec.template} returned more than one row for a game and side.")
        long_frames[spec.template] = frame
    return assemble_features(long_frames, experiment.features)


def run_pipeline(
    source: DataSource,
    strategy: StrategySpec,
    experiment: ExperimentSpec,
    *,
    dry_run: bool = False,
    holdout_unlock: str | None = None,
) -> PipelineResult:
    if holdout_unlock is not None:
        raise ValueError("Holdout unlock is not available in Phase 0.")
    if experiment.strategy_spec_hash and experiment.strategy_spec_hash != strategy.spec_hash:
        raise ValueError("The experiment spec does not belong to this strategy spec.")
    validate_feature_specs(list(experiment.features))

    cohort = build_cohort(source, strategy, experiment)
    gates: list[GateResult] = [gate_cohort_reconciliation(cohort)]
    report: dict[str, Any] = {
        "run_hash": run_hash(strategy, experiment),
        "strategy": strategy.model_dump(mode="json"),
        "experiment": experiment.model_dump(mode="json"),
        "research_mode": "historical",
        "cohort": _cohort_section(cohort),
        "notes": list(cohort.notes),
        "human_decision": "pending",
    }
    if dry_run:
        report["gates"] = [g.model_dump(mode="json") for g in gates]
        return PipelineResult("dry_run", report, gates, cohort)

    included = cohort.included
    if included.empty:
        raise ValueError("No games remain after exclusions.")
    cutoffs = cohort.frame.set_index("nba_game_id")["cutoff_utc"]

    # ----- features and the gates that must pass before any model is trained -----
    wide = build_features(source, cohort, strategy, experiment)
    middle = included["cutoff_utc"].sort_values().iloc[len(included) // 2]
    gates.append(gate_temporal_eligibility(source, list(experiment.features), middle.isoformat()))
    gates.append(gate_feature_timestamps(wide, cutoffs))
    gates.append(
        gate_point_in_time_recomputation(
            source, wide[wide["nba_game_id"].isin(included["nba_game_id"])], included, list(experiment.features), experiment.seed
        )
    )
    report["gates"] = [g.model_dump(mode="json") for g in gates]
    if any(g.failed for g in gates):
        report["verdict_note"] = "A correctness gate failed. No models were trained and no performance numbers are offered."
        return PipelineResult("gate_failed", report, gates, cohort, features=wide)

    # ----- modeling frame -----
    frame = included.merge(wide, on="nba_game_id", how="left")
    frame = clean_model_inputs(frame)
    frame = frame.sort_values(["scheduled_start_utc", "nba_game_id"]).reset_index(drop=True)
    columns = model_feature_columns(frame, list(experiment.features))
    folds = walk_forward_folds(frame, experiment.validation.min_train_games, experiment.validation.test_fold_days)
    if not folds:
        raise ValueError("Not enough games for even one walk-forward fold.")

    oof_parts: list[pd.DataFrame] = []
    chosen: dict[str, list[dict[str, Any]]] = {m.name: [] for m in experiment.models}
    trained_positions: set[int] = set()
    for fold in folds:
        train, test = frame.iloc[fold.train_positions], frame.iloc[fold.test_positions]
        trained_positions.update(int(p) for p in fold.train_positions)
        part = test[["nba_game_id", "game_date", "scheduled_start_utc", "market_home_prob", "home_win"]].copy()
        part["fold"] = fold.index
        part["baseline_constant"] = float(train["home_win"].astype(float).mean())
        for model in experiment.models:
            probabilities, config_used = fit_and_predict(model, train, test, columns, experiment.seed)
            part[f"p_{model.name}"] = probabilities
            chosen[model.name].append({"fold": fold.index, **config_used})
        oof_parts.append(part)
    oof = pd.concat(oof_parts, ignore_index=True)

    y = oof["home_win"].astype(float).to_numpy()
    market = oof["market_home_prob"].astype(float).to_numpy()
    alpha_adjusted = 0.05 / max(1, experiment.trial_count)
    samples = experiment.bootstrap_samples

    baselines = {
        "market": evaluation.probability_metrics(y, market),
        "constant_home_rate": evaluation.probability_metrics(y, oof["baseline_constant"].to_numpy()),
    }
    closing = evaluation.closing_line_home_probability(source.closing_lines(dev_cohort_where(cohort.holdout_start)))
    if len(closing):
        mapped = oof["nba_game_id"].map(closing)
        have = mapped.notna().to_numpy()
        if have.any():
            baselines["closing_line_benchmark_only"] = {
                **evaluation.probability_metrics(y[have], mapped.to_numpy()[have]),
                "market_on_same_games": evaluation.probability_metrics(y[have], market[have]),
            }
    market_table, market_ece = evaluation.calibration_table(y, market)
    baselines["market"]["ece"] = market_ece

    models_report: dict[str, Any] = {}
    bets_by_model: dict[str, pd.DataFrame] = {}
    for index, model in enumerate(experiment.models):
        p = oof[f"p_{model.name}"].to_numpy()
        diff_ll = evaluation.log_loss_values(y, p) - evaluation.log_loss_values(y, market)
        diff_br = evaluation.brier_values(y, p) - evaluation.brier_values(y, market)
        table, ece = evaluation.calibration_table(y, p)
        bets = evaluation.build_bets(oof.assign(model_p=p), "model_p", strategy.confidence_tiers)
        bets_by_model[model.name] = bets
        models_report[model.name] = {
            "family": model.family,
            "include_market_feature": model.include_market_feature,
            "metrics": {**evaluation.probability_metrics(y, p), "ece": ece},
            "versus_market": {
                "log_loss_difference": float(diff_ll.mean()),
                "log_loss_difference_ci95": list(evaluation.bootstrap_mean_ci(diff_ll, samples, experiment.seed + index)),
                "log_loss_difference_ci_trial_adjusted": list(
                    evaluation.bootstrap_mean_ci(diff_ll, samples, experiment.seed + index, alpha=alpha_adjusted)
                ),
                "trial_adjusted_alpha": alpha_adjusted,
                "brier_difference": float(diff_br.mean()),
                "brier_difference_ci95": list(evaluation.bootstrap_mean_ci(diff_br, samples, experiment.seed + index)),
                "note": "Negative means the model beat the market. A confidence interval that includes zero is not evidence of an edge.",
            },
            "calibration": table,
            "tiers": evaluation.tier_stats(bets, samples, experiment.seed + index),
            "chosen_hyperparameters_by_fold": chosen[model.name],
        }

    training_frame = frame.iloc[sorted(trained_positions)]
    gates.append(
        gate_holdout_isolation(
            cohort.holdout_ids, cohort.holdout_start, {"training": training_frame, "evaluation": oof, "modeling_frame": frame}
        )
    )
    report["gates"] = [g.model_dump(mode="json") for g in gates]
    report.update(
        evaluation_games=int(len(oof)),
        folds=[
            {"fold": f.index, "window_start": f.window_start.strftime("%Y-%m-%d"), "test_games": int(len(f.test_positions)),
             "train_games": int(len(f.train_positions))}
            for f in folds
        ],
        feature_columns=columns,
        trial_count=experiment.trial_count,
        baselines=baselines,
        market_calibration=market_table,
        models=models_report,
    )
    report["notes"] += [
        "Stakes are simulated money. Phase 0 charges no fees and no slippage.",
        "Win rate is not skill. A side priced at 0.75 should win about 75% of the time. ROI measures winning more than the price implied.",
        f"Trial count for this run is {experiment.trial_count}; the trial-adjusted interval uses alpha 0.05 / {experiment.trial_count}.",
    ]
    if gates[-1].failed:
        report["verdict_note"] = "The holdout isolation gate failed. Do not use these numbers."
        return PipelineResult("gate_failed", report, gates, cohort, features=wide, oof=oof, bets=bets_by_model)

    final_models = {m.name: fit_final(m, frame, columns, experiment.seed) for m in experiment.models}
    return PipelineResult("completed", report, gates, cohort, features=frame, oof=oof, bets=bets_by_model, final_models=final_models)
