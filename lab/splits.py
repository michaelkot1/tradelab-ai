"""Walk-forward splits. Time ordered, expanding window, never random."""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import pandas as pd


@dataclass(frozen=True)
class Fold:
    index: int
    window_start: pd.Timestamp
    window_end: pd.Timestamp
    train_positions: np.ndarray
    test_positions: np.ndarray


def walk_forward_folds(frame: pd.DataFrame, min_train_games: int, test_fold_days: int) -> list[Fold]:
    """Folds over ``frame`` (needs ``game_date``). Positions index the frame as given.

    Fold k trains on every game dated strictly before its window and tests on the
    games inside the window. The first window starts at the earliest date with at
    least ``min_train_games`` games before it.
    """

    dates = pd.to_datetime(frame["game_date"]).reset_index(drop=True)
    unique_dates = np.sort(dates.unique())
    start = None
    for day in unique_dates:
        if int((dates < day).sum()) >= min_train_games:
            start = pd.Timestamp(day)
            break
    if start is None:
        return []
    last = dates.max()
    folds: list[Fold] = []
    window_start = start
    step = pd.Timedelta(days=test_fold_days)
    while window_start <= last:
        window_end = window_start + step
        test = np.flatnonzero(((dates >= window_start) & (dates < window_end)).to_numpy())
        train = np.flatnonzero((dates < window_start).to_numpy())
        if len(test):
            folds.append(Fold(len(folds), window_start, window_end, train, test))
        window_start = window_end
    return folds
