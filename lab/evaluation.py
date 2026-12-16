"""Metrics, calibration, bootstrap intervals, and confidence-tier bet tracking.

None of this decides pass or fail. It measures. A person reads the report.
"""

from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd

from lab import config
from lab.contracts import ConfidenceTiers

TIER_ORDER = ("high", "medium", "low")
PRICE_FLOOR = 0.01


def _clip(p: np.ndarray | pd.Series) -> np.ndarray:
    return np.clip(np.asarray(p, dtype=float), config.PROBABILITY_CLIP, 1 - config.PROBABILITY_CLIP)


def log_loss_values(y: np.ndarray | pd.Series, p: np.ndarray | pd.Series) -> np.ndarray:
    y = np.asarray(y, dtype=float)
    p = _clip(p)
    return -(y * np.log(p) + (1 - y) * np.log(1 - p))


def brier_values(y: np.ndarray | pd.Series, p: np.ndarray | pd.Series) -> np.ndarray:
    return (np.asarray(p, dtype=float) - np.asarray(y, dtype=float)) ** 2


def bootstrap_mean_ci(values: np.ndarray, samples: int, seed: int, alpha: float = 0.05) -> tuple[float, float]:
    """Percentile interval for the mean of ``values``. Seeded, so a rerun matches."""

    values = np.asarray(values, dtype=float)
    if len(values) == 0:
        return (float("nan"), float("nan"))
    rng = np.random.RandomState(seed)
    indexes = rng.randint(0, len(values), size=(samples, len(values)))
    means = values[indexes].mean(axis=1)
    return (float(np.quantile(means, alpha / 2)), float(np.quantile(means, 1 - alpha / 2)))


def calibration_table(y: np.ndarray, p: np.ndarray, bins: int = config.CALIBRATION_BINS) -> tuple[list[dict[str, Any]], float]:
    y = np.asarray(y, dtype=float)
    p = np.asarray(p, dtype=float)
    edges = np.linspace(0.0, 1.0, bins + 1)
    which = np.clip(np.digitize(p, edges[1:-1], right=False), 0, bins - 1)
    table: list[dict[str, Any]] = []
    ece = 0.0
    for b in range(bins):
        mask = which == b
        n = int(mask.sum())
        if n == 0:
            continue
        predicted, actual = float(p[mask].mean()), float(y[mask].mean())
        ece += n / len(p) * abs(predicted - actual)
        table.append({"bin": f"{edges[b]:.1f}-{edges[b + 1]:.1f}", "games": n, "mean_predicted": predicted, "actual_rate": actual})
    return table, float(ece)


def american_to_probability(odds: float) -> float | None:
    if odds is None or pd.isna(odds) or odds == 0:
        return None
    odds = float(odds)
    return 100.0 / (odds + 100.0) if odds > 0 else -odds / (-odds + 100.0)


def closing_line_home_probability(lines: pd.DataFrame) -> pd.Series:
    """Mean no-vig home probability across providers. Benchmark only, never a feature."""

    if lines is None or lines.empty:
        return pd.Series(dtype=float)
    rows = []
    for row in lines.itertuples(index=False):
        home = american_to_probability(row.close_home_moneyline)
        away = american_to_probability(row.close_away_moneyline)
        if home is None or away is None or home + away <= 0:
            continue
        rows.append((row.nba_game_id, home / (home + away)))
    if not rows:
        return pd.Series(dtype=float)
    frame = pd.DataFrame(rows, columns=["nba_game_id", "p"])
    return frame.groupby("nba_game_id")["p"].mean()


def probability_metrics(y: np.ndarray, p: np.ndarray) -> dict[str, float]:
    return {
        "games": int(len(y)),
        "log_loss": float(log_loss_values(y, p).mean()),
        "brier": float(brier_values(y, p).mean()),
    }


# ----- confidence tiers -----

def _scaled(edge: float, lo_edge: float, hi_edge: float, lo_stake: float, hi_stake: float) -> float:
    share = min(max((edge - lo_edge) / (hi_edge - lo_edge), 0.0), 1.0)
    return lo_stake + share * (hi_stake - lo_stake)


def tier_for_edge(edge: float, tiers: ConfidenceTiers) -> tuple[str, float]:
    """Tier name and simulated stake for an edge (always non-negative)."""

    edge = round(float(edge), 9)  # an edge of exactly 0.08 must not land at 0.0799999
    if edge >= tiers.high_edge:
        return "high", float(tiers.high_stake)
    if edge >= tiers.medium_edge:
        return "medium", _scaled(edge, tiers.medium_edge, tiers.high_edge, tiers.medium_stake_min, tiers.medium_stake_max)
    if edge >= tiers.low_edge:
        return "low", _scaled(edge, tiers.low_edge, tiers.medium_edge, tiers.low_stake_min, tiers.low_stake_max)
    return "none", 0.0


def profit_for_bet(stake: float, price: float, won: bool) -> float:
    """Profit on a binary contract bought at ``price``. A $1,000 win at 0.40 pays $1,500."""

    price = min(max(price, PRICE_FLOOR), 1 - PRICE_FLOOR)
    return stake * (1 - price) / price if won else -stake


def build_bets(oof: pd.DataFrame, probability_column: str, tiers: ConfidenceTiers) -> pd.DataFrame:
    """One row per out-of-fold game with the bet decision, stake, and simulated result.

    Needs: nba_game_id, scheduled_start_utc, market_home_prob, home_win, ``probability_column``.
    """

    records = []
    for row in oof.sort_values(["scheduled_start_utc", "nba_game_id"]).itertuples(index=False):
        q = float(getattr(row, probability_column))
        p = float(row.market_home_prob)
        edge_home = q - p
        side = "home" if edge_home > 0 else "away"
        edge = abs(edge_home)
        price = p if side == "home" else 1.0 - p
        tier, stake = tier_for_edge(edge, tiers)
        won = bool(row.home_win) if side == "home" else not bool(row.home_win)
        profit = profit_for_bet(stake, price, won) if stake > 0 else 0.0
        records.append(
            {
                "nba_game_id": row.nba_game_id,
                "scheduled_start_utc": row.scheduled_start_utc,
                "model_probability": q,
                "market_home_prob": p,
                "side": side,
                "edge": edge,
                "tier": tier,
                "price": price,
                "stake": stake,
                "won": won if stake > 0 else None,
                "profit": profit,
            }
        )
    return pd.DataFrame(records)


def _longest_losing_streak(results: list[bool]) -> int:
    longest = current = 0
    for won in results:
        current = 0 if won else current + 1
        longest = max(longest, current)
    return longest


def _max_drawdown(profits: np.ndarray) -> float:
    if len(profits) == 0:
        return 0.0
    cumulative = np.concatenate([[0.0], np.cumsum(profits)])
    peaks = np.maximum.accumulate(cumulative)
    return float((peaks - cumulative).max())


def _roi_ci(stakes: np.ndarray, profits: np.ndarray, samples: int, seed: int) -> list[float]:
    if len(stakes) < 2:
        return [float("nan"), float("nan")]
    rng = np.random.RandomState(seed)
    idx = rng.randint(0, len(stakes), size=(samples, len(stakes)))
    rois = profits[idx].sum(axis=1) / stakes[idx].sum(axis=1)
    return [float(np.quantile(rois, 0.025)), float(np.quantile(rois, 0.975))]


def tier_stats(bets: pd.DataFrame, samples: int, seed: int) -> dict[str, Any]:
    """Results for each tier and for all bets together. Bets are in chronological order."""

    placed = bets[bets["stake"] > 0]
    out: dict[str, Any] = {}
    for name, subset in [(t, placed[placed["tier"] == t]) for t in TIER_ORDER] + [("all_bets", placed)]:
        n = int(len(subset))
        if n == 0:
            out[name] = {"bets": 0, "wins": 0, "losses": 0}
            continue
        stakes = subset["stake"].to_numpy(dtype=float)
        profits = subset["profit"].to_numpy(dtype=float)
        wins = int(subset["won"].astype(bool).sum())
        out[name] = {
            "bets": n,
            "wins": wins,
            "losses": n - wins,
            "win_rate": wins / n,
            "average_price_paid": float(subset["price"].mean()),
            "total_staked": float(stakes.sum()),
            "profit": float(profits.sum()),
            "roi": float(profits.sum() / stakes.sum()),
            "roi_ci95": _roi_ci(stakes, profits, samples, seed),
            "longest_losing_streak": _longest_losing_streak([bool(w) for w in subset["won"]]),
            "max_drawdown": _max_drawdown(profits),
        }
    rois = [out[t].get("roi") for t in TIER_ORDER]
    if all(r is not None for r in rois):
        out["tier_order_holds"] = bool(rois[0] > rois[1] > rois[2])
    else:
        out["tier_order_holds"] = None
    return out
