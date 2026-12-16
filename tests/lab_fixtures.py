"""Synthetic NBA-like data for lab tests. Fixtures only; no GCS, no PostgreSQL.

Eight teams play four games a day. Team strength drives results and the market
price, so a model built on prior form can learn something real.
"""

from __future__ import annotations

import re
from datetime import date, timedelta
from typing import Any

import duckdb
import numpy as np
import pandas as pd

TEAMS = [f"T{i}" for i in range(8)]
DAYS = 150
START = date(2025, 1, 1)


def _sigmoid(x: float) -> float:
    return 1.0 / (1.0 + np.exp(-x))


def build_world(seed: int = 7, days: int = DAYS) -> dict[str, pd.DataFrame]:
    rng = np.random.RandomState(seed)
    strength = {t: rng.normal(0, 1.0) for t in TEAMS}
    games, logs, injuries, schedule = [], [], [], []
    n = 0
    for d in range(days):
        day = START + timedelta(days=d)
        order = rng.permutation(TEAMS)
        for pair in range(4):
            home, away = str(order[2 * pair]), str(order[2 * pair + 1])
            n += 1
            gid = f"G{n:05d}"
            start = pd.Timestamp(day, tz="UTC") + pd.Timedelta(hours=23, minutes=30)
            true_logit = 0.9 * (strength[home] - strength[away]) + 0.3
            home_win = bool(rng.rand() < _sigmoid(true_logit))
            margin = int(round(6 * (strength[home] - strength[away]) + rng.normal(0, 9)))
            if home_win and margin <= 0:
                margin = abs(margin) + 1
            if not home_win and margin >= 0:
                margin = -abs(margin) - 1
            games.append(dict(nba_game_id=gid, game_date=pd.Timestamp(day), scheduled_start_utc=start,
                              home_team_id=home, away_team_id=away, season_end_year=2025,
                              true_logit=true_logit, home_win=home_win))
            schedule.append(dict(game_id=gid, start_time=start))
            for team, sign, is_home in ((home, 1, True), (away, -1, False)):
                logs.append(dict(team_id=team, game_id=gid, game_date=day, season=2025,
                                 plus_minus=sign * margin, off_rating=110 + rng.normal(0, 4) + sign * margin / 4,
                                 def_rating=110 + rng.normal(0, 4) - sign * margin / 4,
                                 win=(home_win if is_home else not home_win), home=is_home))
                # Report before the cutoff, and a later report after it that must be ignored.
                for player in range(3):
                    injuries.append(dict(game_id=gid, team_id=team, player_id=f"{team}p{player}",
                                         report_time=start - pd.Timedelta(hours=5),
                                         canonical_availability_status="OUT" if player == 0 else "AVAILABLE"))
                    injuries.append(dict(game_id=gid, team_id=team, player_id=f"{team}p{player}",
                                         report_time=start - pd.Timedelta(minutes=30),
                                         canonical_availability_status="OUT"))
    games_df = pd.DataFrame(games)
    # Market is informative but noisy.
    games_df["market_logit"] = games_df["true_logit"] + rng.normal(0, 0.35, size=len(games_df))
    games_df["market_home_prob_true"] = games_df["market_logit"].map(_sigmoid)
    return {"games": games_df, "logs": pd.DataFrame(logs), "injuries": pd.DataFrame(injuries),
            "schedule": pd.DataFrame(schedule)}


def build_duckdb(world: dict[str, pd.DataFrame]) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(":memory:")
    con.execute("SET TimeZone='UTC'")
    con.execute("CREATE SCHEMA nba; CREATE SCHEMA crosswalk;")
    logs, schedule, injuries, games = world["logs"], world["schedule"], world["injuries"], world["games"]
    con.register("logs_df", logs)
    con.register("schedule_df", schedule)
    con.register("injuries_df", injuries)
    con.register("games_df", games)
    con.execute("CREATE TABLE nba.team_game_logs AS SELECT * FROM logs_df")
    con.execute("CREATE TABLE nba.schedule AS SELECT * FROM schedule_df")
    con.execute("CREATE TABLE nba.injury_report AS SELECT * FROM injuries_df")
    con.execute(
        """
        CREATE VIEW crosswalk.verified_games AS
        SELECT nba_game_id, CAST(game_date AS DATE) AS nba_game_date, scheduled_start_utc AS nba_scheduled_start_utc,
               home_team_id AS nba_home_team_id, away_team_id AS nba_away_team_id
        FROM games_df
        """
    )
    return con


_DATE_RE = re.compile(r"DATE '(\d{4}-\d{2}-\d{2})'")


class FixtureSource:
    """DataSource over the synthetic world. Features run the real SQL templates on DuckDB."""

    def __init__(self, world: dict[str, pd.DataFrame] | None = None, *,
                 temporal_errors: list[str] | None = None, with_closing_lines: bool = True, seed: int = 11) -> None:
        self.world = world or build_world()
        self.con = build_duckdb(self.world)
        self.temporal_errors = temporal_errors or []
        self.with_closing_lines = with_closing_lines
        rng = np.random.RandomState(seed)
        games = self.world["games"]
        self.first_is_home = pd.Series(rng.rand(len(games)) < 0.5, index=games["nba_game_id"])
        self.sql_seen: list[str] = []

    def _dev(self, where: str) -> pd.DataFrame:
        games = self.world["games"]
        match = _DATE_RE.search(where)
        if match:
            games = games[games["game_date"] < pd.Timestamp(match.group(1))]
        return games

    def games(self) -> pd.DataFrame:
        return self.world["games"][["nba_game_id", "game_date", "scheduled_start_utc", "home_team_id",
                                    "away_team_id", "season_end_year"]].copy()

    def team_names(self) -> pd.DataFrame:
        return pd.DataFrame([{"team_id": t, "season_end_year": 2025, "full_name": f"City{t} Nick{t}"} for t in TEAMS])

    def moneyline_markets(self, cohort_where: str) -> pd.DataFrame:
        rows = []
        for g in self._dev(cohort_where).itertuples(index=False):
            first_home = bool(self.first_is_home[g.nba_game_id])
            home, away = f"Nick{g.home_team_id}", f"Nick{g.away_team_id}"
            outcomes = [home, away] if first_home else [away, home]
            rows.append(dict(nba_game_id=g.nba_game_id, condition_id=f"c-{g.nba_game_id}", outcomes=outcomes,
                             token_ids=[f"tok-{g.nba_game_id}-0", f"tok-{g.nba_game_id}-1"]))
        return pd.DataFrame(rows)

    def last_prices(self, cohort_where: str, offset_minutes: int, months: list[str]) -> pd.DataFrame:
        rows = []
        for g in self._dev(cohort_where).itertuples(index=False):
            p_home = float(g.market_home_prob_true)
            first_home = bool(self.first_is_home[g.nba_game_id])
            cutoff = g.scheduled_start_utc - pd.Timedelta(minutes=offset_minutes)
            rows.append(dict(nba_game_id=g.nba_game_id, condition_id=f"c-{g.nba_game_id}",
                             token_id=f"tok-{g.nba_game_id}-0", price_ts=cutoff - pd.Timedelta(minutes=2),
                             price=p_home if first_home else 1 - p_home, fidelity="minute"))
        return pd.DataFrame(rows)

    def game_results(self, cohort_where: str) -> pd.DataFrame:
        return self._dev(cohort_where)[["nba_game_id", "home_win"]].copy()

    def closing_lines(self, cohort_where: str) -> pd.DataFrame:
        columns = ["nba_game_id", "provider", "close_home_moneyline", "close_away_moneyline"]
        if not self.with_closing_lines:
            return pd.DataFrame(columns=columns)
        rows = []
        for g in self._dev(cohort_where).itertuples(index=False):
            p = float(g.market_home_prob_true)
            home = -100 * p / (1 - p) if p >= 0.5 else 100 * (1 - p) / p
            away = -100 * (1 - p) / p if p < 0.5 else 100 * p / (1 - p)
            rows.append(dict(nba_game_id=g.nba_game_id, provider="fixture", close_home_moneyline=home,
                             close_away_moneyline=away))
        return pd.DataFrame(rows, columns=columns)

    def feature_rows(self, sql: str) -> pd.DataFrame:
        self.sql_seen.append(sql)
        frame = self.con.execute(sql).df()
        if "source_max_ts" in frame.columns:
            frame["source_max_ts"] = pd.to_datetime(frame["source_max_ts"], utc=True)
        return frame

    def recompute_inputs(self, game_ids: list[str], earliest_date: str) -> dict[str, pd.DataFrame]:
        logs = self.world["logs"].copy()
        logs["game_date"] = pd.to_datetime(logs["game_date"])
        logs = logs[logs["game_date"] >= pd.Timestamp(earliest_date)]
        inj = self.world["injuries"]
        inj = inj[inj["game_id"].isin(game_ids)].copy()
        inj["report_time"] = pd.to_datetime(inj["report_time"], utc=True)
        return {"logs": logs, "injuries": inj}

    def temporal_check(self, datasets: list[str], prediction_time: str) -> dict[str, Any]:
        return {"eligible": not self.temporal_errors, "conditional": True, "errors": list(self.temporal_errors),
                "warnings": ["predicates applied in templates"]}

    def revisions(self) -> dict[str, Any]:
        return {}
