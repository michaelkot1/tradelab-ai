"""Pydantic contracts between agents (later) and deterministic services.

Every contract is historical only. Specs are frozen and hashed so a run can be
identified and reproduced from its spec.
"""

from __future__ import annotations

import hashlib
import itertools
import json
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


def canonical_json(payload: Any) -> str:
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str)


def sha256_json(payload: Any) -> str:
    return hashlib.sha256(canonical_json(payload).encode("utf-8")).hexdigest()


class _Frozen(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class ConfidenceTiers(_Frozen):
    """Edge cutoffs and simulated stakes. Edge is model minus market probability."""

    low_edge: float = Field(0.03, gt=0, lt=1)
    medium_edge: float = Field(0.05, gt=0, lt=1)
    high_edge: float = Field(0.08, gt=0, lt=1)
    low_stake_min: float = Field(100.0, gt=0)
    low_stake_max: float = Field(200.0, gt=0)
    medium_stake_min: float = Field(500.0, gt=0)
    medium_stake_max: float = Field(750.0, gt=0)
    high_stake: float = Field(1000.0, gt=0)

    @model_validator(mode="after")
    def _ordered(self) -> "ConfidenceTiers":
        if not self.low_edge < self.medium_edge < self.high_edge:
            raise ValueError("Edge cutoffs must satisfy low < medium < high.")
        if not self.low_stake_min <= self.low_stake_max:
            raise ValueError("low_stake_min must not exceed low_stake_max.")
        if not self.medium_stake_min <= self.medium_stake_max:
            raise ValueError("medium_stake_min must not exceed medium_stake_max.")
        if not self.low_stake_max <= self.medium_stake_min <= self.medium_stake_max <= self.high_stake:
            raise ValueError("Stakes must rise with tier: low <= medium <= high.")
        return self


class StrategySpec(_Frozen):
    title: str = Field(min_length=3)
    hypothesis: str = Field(min_length=10)
    market: Literal["polymarket_moneyline"] = "polymarket_moneyline"
    cohort: Literal["verified_games"] = "verified_games"
    target: Literal["home_win"] = "home_win"
    prediction_offset_minutes: int = Field(120, ge=1, le=24 * 60)
    max_price_age_minutes: int = Field(120, ge=1, le=360)
    edge_definition: str = Field(
        "Model home-win probability minus market home-win probability at the cutoff.",
        min_length=10,
    )
    confidence_tiers: ConfidenceTiers = ConfidenceTiers()
    research_mode: Literal["historical"] = "historical"

    @property
    def spec_hash(self) -> str:
        return sha256_json(self.model_dump(mode="json"))


class FeatureSpec(_Frozen):
    template: str
    params: dict[str, int] = Field(default_factory=dict)


class ModelSpec(_Frozen):
    name: str = Field(min_length=1)
    family: Literal["logistic", "xgboost"]
    include_market_feature: bool = False
    grid: dict[str, list[float | int]] = Field(default_factory=dict)

    @field_validator("grid")
    @classmethod
    def _non_empty_lists(cls, grid: dict[str, list[float | int]]) -> dict[str, list[float | int]]:
        for key, values in grid.items():
            if not values:
                raise ValueError(f"Grid entry {key} is empty.")
        return grid

    @property
    def grid_size(self) -> int:
        size = 1
        for values in self.grid.values():
            size *= len(values)
        return size

    def configs(self) -> list[dict[str, float | int]]:
        keys = sorted(self.grid)
        if not keys:
            return [{}]
        return [dict(zip(keys, combo)) for combo in itertools.product(*(self.grid[k] for k in keys))]


class ValidationSpec(_Frozen):
    """Walk-forward settings. Folds are time ordered. There are no random folds."""

    min_train_games: int = Field(400, ge=50)
    test_fold_days: int = Field(30, ge=7)


class ExperimentSpec(_Frozen):
    name: str = Field(min_length=3)
    strategy_spec_hash: str | None = None
    features: list[FeatureSpec] = Field(min_length=1)
    models: list[ModelSpec] = Field(min_length=1)
    validation: ValidationSpec = ValidationSpec()
    holdout_months: int = Field(5, ge=1, le=24)
    trial_budget: int = Field(50, ge=1)
    seed: int = 20260101
    bootstrap_samples: int = Field(2000, ge=200)
    research_mode: Literal["historical"] = "historical"

    @model_validator(mode="after")
    def _unique_and_budgeted(self) -> "ExperimentSpec":
        names = [m.name for m in self.models]
        if len(names) != len(set(names)):
            raise ValueError("Model names must be unique.")
        templates = [f.template for f in self.features]
        if len(templates) != len(set(templates)):
            raise ValueError("A feature template may appear once.")
        if self.trial_count > self.trial_budget:
            raise ValueError(f"Spec needs {self.trial_count} trials; trial_budget is {self.trial_budget}.")
        return self

    @property
    def trial_count(self) -> int:
        return sum(model.grid_size for model in self.models)

    @property
    def spec_hash(self) -> str:
        return sha256_json(self.model_dump(mode="json"))


def run_hash(strategy: StrategySpec, experiment: ExperimentSpec) -> str:
    return sha256_json({"strategy": strategy.spec_hash, "experiment": experiment.spec_hash})


GateStatus = Literal["passed", "failed", "not_applicable"]


class GateResult(_Frozen):
    name: str
    status: GateStatus
    measured: Any = None
    threshold: Any = None
    detail: str = ""

    @property
    def failed(self) -> bool:
        return self.status == "failed"


class RunRecord(BaseModel):
    model_config = ConfigDict(extra="forbid")

    run_id: str
    run_hash: str
    status: Literal["completed", "failed", "gate_failed", "dry_run", "reused"]
    experiment_id: str | None = None
    artifact_root: str | None = None
    gates_passed: bool | None = None
    human_decision: Literal["pending", "approved", "rejected", "needs_more_work"] = "pending"
    persisted_to_lab_schema: bool = False
    message: str = ""
    report: dict[str, Any] = Field(default_factory=dict)


def load_spec(path: str | Path) -> tuple[StrategySpec, ExperimentSpec]:
    """Load a spec file holding {"strategy": {...}, "experiment": {...}}."""

    payload = json.loads(Path(path).read_text(encoding="utf-8"))
    if set(payload) - {"strategy", "experiment"}:
        raise ValueError("Spec file may contain only 'strategy' and 'experiment'.")
    strategy = StrategySpec.model_validate(payload["strategy"])
    experiment = ExperimentSpec.model_validate(payload["experiment"])
    if experiment.strategy_spec_hash and experiment.strategy_spec_hash != strategy.spec_hash:
        raise ValueError("experiment.strategy_spec_hash does not match the strategy in this file.")
    return strategy, experiment
