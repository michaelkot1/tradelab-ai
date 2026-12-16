"""Baselines and candidate models with seeded, time-ordered tuning.

Tuning never looks at the test fold: hyperparameters are chosen on the last
slice (by time) of the training data, then the model is refit on all of it.
"""

from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

from lab import config
from lab.contracts import ModelSpec
from lab.evaluation import log_loss_values


def market_logit(probabilities: pd.Series) -> pd.Series:
    clipped = probabilities.astype(float).clip(config.MARKET_FEATURE_CLIP, 1 - config.MARKET_FEATURE_CLIP)
    return np.log(clipped / (1 - clipped))


def design_matrix(frame: pd.DataFrame, columns: list[str], include_market: bool) -> pd.DataFrame:
    matrix = frame[columns].astype(float).copy()
    if include_market:
        matrix["market_logit"] = market_logit(frame["market_home_prob"]).to_numpy()
    return matrix


def make_estimator(model: ModelSpec, params: dict[str, Any], seed: int):
    if model.family == "logistic":
        return Pipeline(
            [
                ("impute", SimpleImputer(strategy="median", keep_empty_features=True)),
                ("scale", StandardScaler()),
                ("clf", LogisticRegression(C=float(params.get("C", 1.0)), max_iter=2000, random_state=seed)),
            ]
        )
    if model.family == "xgboost":
        from xgboost import XGBClassifier

        return XGBClassifier(
            n_estimators=int(params.get("n_estimators", 100)),
            max_depth=int(params.get("max_depth", 3)),
            learning_rate=float(params.get("learning_rate", 0.05)),
            subsample=1.0,
            colsample_bytree=1.0,
            eval_metric="logloss",
            tree_method="hist",
            n_jobs=1,
            random_state=seed,
            verbosity=0,
        )
    raise ValueError(f"Unknown model family {model.family!r}.")


def _predict(estimator, matrix: pd.DataFrame) -> np.ndarray:
    return estimator.predict_proba(matrix)[:, 1]


def choose_config(model: ModelSpec, train_x: pd.DataFrame, train_y: np.ndarray, seed: int) -> dict[str, Any]:
    """Pick the grid entry with the lowest log loss on the latest slice of training data."""

    configs = model.configs()
    if len(configs) == 1:
        return configs[0]
    cut = int(len(train_x) * (1 - config.INNER_VALIDATION_FRACTION))
    fit_x, val_x = train_x.iloc[:cut], train_x.iloc[cut:]
    fit_y, val_y = train_y[:cut], train_y[cut:]
    best, best_loss = configs[0], float("inf")
    for candidate in configs:
        estimator = make_estimator(model, candidate, seed)
        estimator.fit(fit_x, fit_y)
        loss = float(log_loss_values(val_y, _predict(estimator, val_x)).mean())
        if loss < best_loss - 1e-12:
            best, best_loss = candidate, loss
    return best


def fit_and_predict(
    model: ModelSpec, train: pd.DataFrame, test: pd.DataFrame, columns: list[str], seed: int
) -> tuple[np.ndarray, dict[str, Any]]:
    """Fit on ``train`` (time ordered) and predict home-win probability for ``test``."""

    train_x = design_matrix(train, columns, model.include_market_feature)
    test_x = design_matrix(test, columns, model.include_market_feature)
    train_y = train["home_win"].astype(int).to_numpy()
    chosen = choose_config(model, train_x, train_y, seed)
    estimator = make_estimator(model, chosen, seed)
    estimator.fit(train_x, train_y)
    return _predict(estimator, test_x), chosen


def fit_final(model: ModelSpec, frame: pd.DataFrame, columns: list[str], seed: int):
    """Refit on every development game. Saved as an artifact, not used for evaluation."""

    x = design_matrix(frame, columns, model.include_market_feature)
    y = frame["home_win"].astype(int).to_numpy()
    chosen = choose_config(model, x, y, seed)
    estimator = make_estimator(model, chosen, seed)
    estimator.fit(x, y)
    return estimator, chosen
