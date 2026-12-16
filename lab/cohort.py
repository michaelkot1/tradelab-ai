"""Verified-game cohort: holdout split, market price at the cutoff, outcome mapping.

Every verified game ends up in exactly one bucket: holdout, included, or
excluded with a reason. The counts add up to the verified total. Nothing is
guessed: an ambiguous outcome-to-team mapping or a stale price excludes the game.
"""

from __future__ import annotations

import re
from collections import Counter
from dataclasses import dataclass, field
from datetime import timedelta

import pandas as pd

from lab import config
from lab.contracts import ExperimentSpec, StrategySpec
from lab.datasource import DataSource, dev_cohort_where

EXCLUSION_REASONS = (
    "no_moneyline_market",
    "multiple_moneyline_markets",
    "ambiguous_outcome_mapping",
    "price_token_mismatch",
    "no_price_in_lookback",
    "stale_price",
    "no_game_result",
)


@dataclass
class Cohort:
    frame: pd.DataFrame  # one row per dev game; `included` and `exclusion_reason` columns
    total_verified: int
    holdout_start: str
    holdout_games: int
    holdout_ids: frozenset[str]
    exclusions: dict[str, int]
    staleness_sensitivity: dict[int, int]
    max_price_age_minutes: int
    notes: list[str] = field(default_factory=list)

    @property
    def included(self) -> pd.DataFrame:
        return self.frame[self.frame["included"]].reset_index(drop=True)

    def reconciliation(self) -> dict[str, int]:
        return {
            "total_verified": self.total_verified,
            "holdout": self.holdout_games,
            "dev_total": int(len(self.frame)),
            "dev_included": int(self.frame["included"].sum()),
            "dev_excluded": int((~self.frame["included"]).sum()),
        }

    def is_consistent(self) -> bool:
        r = self.reconciliation()
        return (
            r["holdout"] + r["dev_total"] == r["total_verified"]
            and r["dev_included"] + sum(self.exclusions.values()) == r["dev_total"]
        )


def split_holdout(games: pd.DataFrame, holdout_months: int) -> tuple[pd.DataFrame, pd.DataFrame, str]:
    """Last ``holdout_months`` calendar months of the verified cohort are the holdout."""

    latest = games["game_date"].max()
    last_dev_day = (latest - pd.DateOffset(months=holdout_months)).normalize()
    # Dev games are strictly before the boundary; holdout games are on or after it.
    boundary_ts = last_dev_day + timedelta(days=1)
    dev = games[games["game_date"] < boundary_ts]
    holdout = games[games["game_date"] >= boundary_ts]
    return dev.reset_index(drop=True), holdout.reset_index(drop=True), boundary_ts.strftime("%Y-%m-%d")


def _norm(text: str) -> str:
    return re.sub(r"[^a-z0-9 ]", "", text.lower()).strip()


def _team_for_nickname(nickname: str, candidates: dict[str, str]) -> str | None:
    """Return the one candidate team whose full name ends with the nickname."""

    nick = _norm(nickname)
    if not nick:
        return None
    hits = [tid for tid, full in candidates.items() if _norm(full) == nick or _norm(full).endswith(" " + nick)]
    return hits[0] if len(hits) == 1 else None


def map_first_outcome(outcomes, home_id: str, away_id: str, names: dict[str, str]) -> str | None:
    """Which side ('home' or 'away') the first outcome label refers to, or None if unclear."""

    if outcomes is None or len(outcomes) != 2:
        return None
    candidates = {home_id: names.get(home_id, ""), away_id: names.get(away_id, "")}
    if not all(candidates.values()):
        return None
    first = _team_for_nickname(outcomes[0], candidates)
    second = _team_for_nickname(outcomes[1], candidates)
    if first is None or second is None or first == second:
        return None
    return "home" if first == home_id else "away"


def build_cohort(source: DataSource, strategy: StrategySpec, experiment: ExperimentSpec) -> Cohort:
    games = source.games()
    if games.empty:
        raise ValueError("No verified games were returned.")
    dev, holdout, holdout_start = split_holdout(games, experiment.holdout_months)
    where = dev_cohort_where(holdout_start)

    offset = pd.Timedelta(minutes=strategy.prediction_offset_minutes)
    dev = dev.copy()
    dev["cutoff_utc"] = dev["scheduled_start_utc"] - offset

    markets = source.moneyline_markets(where)
    counts = markets.groupby("nba_game_id").size() if not markets.empty else pd.Series(dtype=int)
    single = markets[markets["nba_game_id"].isin(counts[counts == 1].index)].set_index("nba_game_id") if not markets.empty else markets

    months: set[str] = set()
    for cutoff in dev["cutoff_utc"]:
        for moment in (cutoff - pd.Timedelta(minutes=config.PRICE_LOOKBACK_MINUTES), cutoff):
            months.add(moment.strftime("%Y-%m"))
    prices = source.last_prices(where, strategy.prediction_offset_minutes, sorted(months)) if len(dev) else pd.DataFrame()
    prices = prices.drop_duplicates(["nba_game_id"]).set_index("nba_game_id") if not prices.empty else prices

    results = source.game_results(where)
    results = results.drop_duplicates(["nba_game_id"]).set_index("nba_game_id") if not results.empty else results

    team_names = source.team_names()
    names_by_season: dict[int, dict[str, str]] = {}
    for row in team_names.itertuples(index=False):
        names_by_season.setdefault(int(row.season_end_year), {})[str(row.team_id)] = str(row.full_name)

    records = []
    for game in dev.itertuples(index=False):
        row = game._asdict()
        row.update(
            included=False, exclusion_reason=None, condition_id=None, first_outcome_side=None,
            price_at_cutoff=None, price_ts=None, price_age_minutes=None, price_fidelity=None,
            market_home_prob=None, home_win=None,
        )
        gid = game.nba_game_id
        if gid in results.index:
            row["home_win"] = bool(results.loc[gid, "home_win"])
        n_markets = int(counts.get(gid, 0)) if len(counts) else 0
        reason = None
        side = None
        if n_markets == 0:
            reason = "no_moneyline_market"
        elif n_markets > 1:
            reason = "multiple_moneyline_markets"
        else:
            market = single.loc[gid]
            names = names_by_season.get(int(game.season_end_year), {})
            side = map_first_outcome(list(market["outcomes"]), str(game.home_team_id), str(game.away_team_id), names)
            row["condition_id"] = market["condition_id"]
            row["first_outcome_side"] = side
            if side is None:
                reason = "ambiguous_outcome_mapping"
            elif gid not in prices.index if len(prices) else True:
                reason = "no_price_in_lookback"
            else:
                price_row = prices.loc[gid]
                token_ids = list(market["token_ids"])
                if str(price_row["token_id"]) != str(token_ids[0]):
                    reason = "price_token_mismatch"
                else:
                    age = (game.cutoff_utc - price_row["price_ts"]).total_seconds() / 60.0
                    row.update(
                        price_at_cutoff=float(price_row["price"]), price_ts=price_row["price_ts"],
                        price_age_minutes=age, price_fidelity=price_row["fidelity"],
                    )
                    p = float(price_row["price"])
                    row["market_home_prob"] = p if side == "home" else 1.0 - p
                    if age > strategy.max_price_age_minutes:
                        reason = "stale_price"
        if reason is None and row["home_win"] is None:
            reason = "no_game_result"
        row["exclusion_reason"] = reason
        row["included"] = reason is None
        records.append(row)

    frame = pd.DataFrame(records)
    exclusions = Counter(frame.loc[~frame["included"], "exclusion_reason"])
    usable_age = frame[frame["price_age_minutes"].notna()]["price_age_minutes"]
    sensitivity = {limit: int((usable_age <= limit).sum()) for limit in config.STALENESS_SENSITIVITY_MINUTES}

    notes = [
        "Polymarket prices record the first outcome token only. The opposite side is priced as 1 minus that price (no spread).",
        "The cutoff price is the last print at or before the cutoff, of any fidelity.",
    ]
    return Cohort(
        frame=frame,
        total_verified=int(len(games)),
        holdout_start=holdout_start,
        holdout_games=int(len(holdout)),
        holdout_ids=frozenset(holdout["nba_game_id"]),
        exclusions={reason: int(exclusions.get(reason, 0)) for reason in EXCLUSION_REASONS if exclusions.get(reason, 0)},
        staleness_sensitivity=sensitivity,
        max_price_age_minutes=strategy.max_price_age_minutes,
        notes=notes,
    )
