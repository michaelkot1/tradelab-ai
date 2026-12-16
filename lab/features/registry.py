"""Registered point-in-time feature templates.

Each template is a guarded SELECT (``templates/*.sql``) that returns one row per
(game, side) with its feature columns plus ``source_max_ts``: the latest source
timestamp that fed the row. The feature-timestamp gate requires that to be
earlier than the game's cutoff.

Each template also has an independent pandas implementation (``recompute``).
The recomputation gate compares the two for a sample of games, so a template
that quietly looks forward in time shows up as a mismatch.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from string import Template
from typing import Any, Callable

import numpy as np
import pandas as pd

from lab import config
from lab.contracts import FeatureSpec

TEMPLATE_DIR = Path(__file__).resolve().parent / "templates"


@dataclass(frozen=True)
class FeatureTemplate:
    name: str
    description: str
    source_datasets: tuple[str, ...]
    default_params: dict[str, int]
    feature_columns: tuple[str, ...]
    # Columns turned into home-minus-away differences. Others keep home_/away_ copies.
    diff_columns: tuple[str, ...]
    recompute: Callable[[dict[str, pd.DataFrame], pd.Series, str, dict[str, int]], dict[str, float]]
    temporal_note: str = ""
    params_allowed: dict[str, tuple[int, int]] = field(default_factory=dict)

    def resolved_params(self, params: dict[str, int]) -> dict[str, int]:
        unknown = set(params) - set(self.default_params)
        if unknown:
            raise ValueError(f"Template {self.name} has no parameters {sorted(unknown)}.")
        merged = {**self.default_params, **params}
        for key, (low, high) in self.params_allowed.items():
            if not low <= int(merged[key]) <= high:
                raise ValueError(f"Template {self.name} parameter {key} must be in [{low}, {high}].")
        return {k: int(v) for k, v in merged.items()}

    def render(self, *, cohort_where: str, offset_minutes: int, params: dict[str, int]) -> str:
        values = self.resolved_params(params)
        text = (TEMPLATE_DIR / f"{self.name}.sql").read_text(encoding="utf-8")
        return Template(text).substitute(
            cohort_where=cohort_where,
            offset_minutes=int(offset_minutes),
            allowance_hours=int(config.GAME_COMPLETION_ALLOWANCE_HOURS),
            **{"window": values.get("window", 0)},
        )


def _prior_logs(frames: dict[str, pd.DataFrame], team_id: str, game_id: str) -> pd.DataFrame:
    logs = frames["logs"]
    team = logs[logs["team_id"] == team_id].sort_values(["game_date", "game_id"]).reset_index(drop=True)
    index = team.index[team["game_id"] == game_id]
    if len(index) != 1:
        return team.iloc[0:0]
    return team.iloc[: int(index[0])]


def _nan_mean(series: pd.Series) -> float:
    return float(series.mean()) if len(series) else float("nan")


def _recompute_form(frames, game, side, params):
    team_id = game["home_team_id"] if side == "home" else game["away_team_id"]
    prior = _prior_logs(frames, team_id, game["nba_game_id"]).tail(params["window"])
    return {
        "form_plus_minus": _nan_mean(prior["plus_minus"]),
        "form_off_rating": _nan_mean(prior["off_rating"]),
        "form_def_rating": _nan_mean(prior["def_rating"]),
        "form_win_rate": _nan_mean(prior["win"].astype(float)),
        "form_games": float(len(prior)),
    }


def _recompute_rest(frames, game, side, params):
    team_id = game["home_team_id"] if side == "home" else game["away_team_id"]
    prior = _prior_logs(frames, team_id, game["nba_game_id"])
    current = frames["logs"]
    current_date = current[(current["team_id"] == team_id) & (current["game_id"] == game["nba_game_id"])]["game_date"].iloc[0]
    days_rest = float((current_date - prior["game_date"].iloc[-1]).days) if len(prior) else float("nan")
    window = prior[(prior["game_date"] >= current_date - pd.Timedelta(days=7)) & (prior["game_date"] < current_date)]
    return {"days_rest": days_rest, "games_last_7d": float(len(window))}


def _recompute_record(frames, game, side, params):
    team_id = game["home_team_id"] if side == "home" else game["away_team_id"]
    prior = _prior_logs(frames, team_id, game["nba_game_id"])
    current = frames["logs"]
    season = current[(current["team_id"] == team_id) & (current["game_id"] == game["nba_game_id"])]["season"].iloc[0]
    prior = prior[prior["season"] == season]
    return {
        "std_wins": float(prior["win"].astype(float).sum()) if len(prior) else float("nan"),
        "std_games": float(len(prior)),
    }


def _recompute_injury(frames, game, side, params):
    team_id = game["home_team_id"] if side == "home" else game["away_team_id"]
    injuries = frames["injuries"]
    rows = injuries[(injuries["game_id"] == game["nba_game_id"]) & (injuries["team_id"] == team_id)]
    rows = rows[rows["report_time"] < game["cutoff_utc"]]
    if rows.empty:
        return {"n_out": 0.0, "n_doubtful": 0.0, "n_questionable": 0.0, "injury_report_available": 0.0}
    latest = rows[rows["report_time"] == rows["report_time"].max()]
    status = latest["canonical_availability_status"]
    return {
        "n_out": float((status == "OUT").sum()),
        "n_doubtful": float((status == "DOUBTFUL").sum()),
        "n_questionable": float((status == "QUESTIONABLE").sum()),
        "injury_report_available": 1.0,
    }


REGISTRY: dict[str, FeatureTemplate] = {
    template.name: template
    for template in (
        FeatureTemplate(
            name="team_form_rolling",
            description="Mean plus/minus, offensive and defensive rating, and win rate over each team's prior N games.",
            source_datasets=("nba.team_game_logs", "nba.schedule"),
            default_params={"window": 10},
            params_allowed={"window": (3, 40)},
            feature_columns=("form_plus_minus", "form_off_rating", "form_def_rating", "form_win_rate", "form_games"),
            diff_columns=("form_plus_minus", "form_off_rating", "form_def_rating", "form_win_rate"),
            recompute=_recompute_form,
            temporal_note="Frame ends at the previous game. Prior games only.",
        ),
        FeatureTemplate(
            name="rest_and_schedule",
            description="Days since the previous game and games played in the prior seven days.",
            source_datasets=("nba.team_game_logs", "nba.schedule"),
            default_params={},
            feature_columns=("days_rest", "games_last_7d"),
            diff_columns=("days_rest", "games_last_7d"),
            recompute=_recompute_rest,
            temporal_note="Uses prior game dates only.",
        ),
        FeatureTemplate(
            name="season_to_date_record",
            description="Wins and games played earlier in the same season.",
            source_datasets=("nba.team_game_logs", "nba.schedule"),
            default_params={},
            feature_columns=("std_wins", "std_games"),
            diff_columns=(),
            recompute=_recompute_record,
            temporal_note="Same-season prior games only.",
        ),
        FeatureTemplate(
            name="injury_report_counts",
            description="Players listed out, doubtful, or questionable in the latest report before the cutoff.",
            source_datasets=("nba.injury_report",),
            default_params={},
            feature_columns=("n_out", "n_doubtful", "n_questionable", "injury_report_available"),
            diff_columns=("n_out", "n_doubtful", "n_questionable"),
            recompute=_recompute_injury,
            temporal_note="Reports with report_time strictly before the cutoff.",
        ),
    )
}


def get_template(name: str) -> FeatureTemplate:
    try:
        return REGISTRY[name]
    except KeyError as exc:
        raise ValueError(f"Unknown feature template {name!r}. Registered: {sorted(REGISTRY)}.") from exc


def list_feature_templates() -> list[dict[str, Any]]:
    """Menu an experiment designer chooses from."""

    return [
        {
            "name": t.name,
            "description": t.description,
            "source_datasets": list(t.source_datasets),
            "parameters": dict(t.default_params),
            "feature_columns": list(t.feature_columns),
            "temporal_note": t.temporal_note,
        }
        for t in REGISTRY.values()
    ]


def validate_feature_specs(specs: list[FeatureSpec]) -> None:
    for spec in specs:
        get_template(spec.template).resolved_params(spec.params)


def source_datasets_for(specs: list[FeatureSpec]) -> list[str]:
    names: list[str] = []
    for spec in specs:
        for dataset in get_template(spec.template).source_datasets:
            if dataset not in names:
                names.append(dataset)
    return names


def assemble_features(long_frames: dict[str, pd.DataFrame], specs: list[FeatureSpec]) -> pd.DataFrame:
    """Pivot per-template (game, side) rows into one wide frame keyed by nba_game_id.

    Columns: ``home_<f>`` / ``away_<f>`` for every feature, ``diff_<f>`` where the
    template declares a difference, and ``src_<template>_<side>`` timestamps.
    """

    wide: pd.DataFrame | None = None
    for spec in specs:
        template = get_template(spec.template)
        frame = long_frames[spec.template]
        parts = []
        for side in ("home", "away"):
            part = frame[frame["side"] == side].drop(columns=["side"]).set_index("nba_game_id")
            rename = {c: f"{side}_{c}" for c in template.feature_columns}
            rename["source_max_ts"] = f"src_{template.name}_{side}"
            parts.append(part.rename(columns=rename))
        merged = parts[0].join(parts[1], how="outer")
        for column in template.diff_columns:
            merged[f"diff_{column}"] = merged[f"home_{column}"] - merged[f"away_{column}"]
        wide = merged if wide is None else wide.join(merged, how="outer")
    assert wide is not None
    return wide.reset_index()


def model_feature_columns(frame: pd.DataFrame, specs: list[FeatureSpec]) -> list[str]:
    columns: list[str] = []
    for spec in specs:
        template = get_template(spec.template)
        for column in template.diff_columns:
            columns.append(f"diff_{column}")
        for column in template.feature_columns:
            if column not in template.diff_columns:
                columns.extend([f"home_{column}", f"away_{column}"])
    if "diff_std_win_pct" in frame.columns:
        columns.append("diff_std_win_pct")
    return [c for c in columns if c in frame.columns]


def clean_model_inputs(frame: pd.DataFrame) -> pd.DataFrame:
    """Cap days of rest so the first game after a break is not an outlier."""

    out = frame.copy()
    for column in [c for c in out.columns if "days_rest" in c]:
        if column.startswith("diff_"):
            continue
        out[column] = out[column].clip(upper=config.FEATURE_DAYS_REST_CAP)
    if "home_days_rest" in out.columns and "away_days_rest" in out.columns:
        out["diff_days_rest"] = out["home_days_rest"] - out["away_days_rest"]
    for side in ("home", "away"):
        if f"{side}_std_wins" in out.columns and f"{side}_std_games" in out.columns:
            games = out[f"{side}_std_games"].replace(0, np.nan)
            out[f"{side}_std_win_pct"] = out[f"{side}_std_wins"] / games
    if "home_std_win_pct" in out.columns:
        out["diff_std_win_pct"] = out["home_std_win_pct"] - out["away_std_win_pct"]
    return out
