"""Data access for the lab. The only module that talks to the research layer.

``SessionDataSource`` runs guarded SQL through one ``ResearchSession`` (and so
inherits its SQL guard, GCS handling, and provenance recording). The pipeline
depends only on the ``DataSource`` protocol, so tests can supply fixtures.
"""

from __future__ import annotations

import re
from typing import Any, Protocol

import pandas as pd

from lab import config

_ID_RE = re.compile(r"^[0-9A-Za-z_\-]+$")
_MONTH_RE = re.compile(r"^\d{4}-\d{2}$")
_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


class DataSource(Protocol):
    def games(self) -> pd.DataFrame: ...
    def team_names(self) -> pd.DataFrame: ...
    def moneyline_markets(self, cohort_where: str) -> pd.DataFrame: ...
    def last_prices(self, cohort_where: str, offset_minutes: int, months: list[str]) -> pd.DataFrame: ...
    def game_results(self, cohort_where: str) -> pd.DataFrame: ...
    def closing_lines(self, cohort_where: str) -> pd.DataFrame: ...
    def feature_rows(self, sql: str) -> pd.DataFrame: ...
    def recompute_inputs(self, game_ids: list[str], earliest_date: str) -> dict[str, pd.DataFrame]: ...
    def temporal_check(self, datasets: list[str], prediction_time: str) -> dict[str, Any]: ...
    def revisions(self) -> dict[str, Any]: ...


def dev_cohort_where(holdout_start: str) -> str:
    if not _DATE_RE.match(holdout_start):
        raise ValueError("holdout_start must be YYYY-MM-DD.")
    return f"x.nba_game_date < DATE '{holdout_start}'"


def _frame(result) -> pd.DataFrame:
    columns = [c["name"] for c in result.columns]
    return pd.DataFrame(result.rows, columns=columns)


def _utc(frame: pd.DataFrame, *columns: str) -> pd.DataFrame:
    for column in columns:
        if column in frame.columns:
            frame[column] = pd.to_datetime(frame[column], utc=True)
    return frame


class SessionDataSource:
    def __init__(self, session, catalog=None) -> None:
        self.session = session
        self.catalog = catalog
        self._revisions: dict[str, Any] = {}

    def _run(self, sql: str, parameters=None) -> pd.DataFrame:
        result = self.session.query(
            sql,
            parameters,
            research_mode="historical",
            max_rows=100_000,
            timeout_seconds=config.QUERY_TIMEOUT_SECONDS,
        )
        self._revisions = dict(result.revisions or {})
        return _frame(result)

    def games(self) -> pd.DataFrame:
        frame = self._run(
            """
            SELECT nba_game_id, nba_game_date AS game_date, nba_scheduled_start_utc AS scheduled_start_utc,
                   nba_home_team_id AS home_team_id, nba_away_team_id AS away_team_id,
                   nba_season_end_year AS season_end_year
            FROM crosswalk.verified_games
            ORDER BY nba_game_id
            """
        )
        frame["game_date"] = pd.to_datetime(frame["game_date"]).dt.tz_localize(None)
        return _utc(frame, "scheduled_start_utc")

    def team_names(self) -> pd.DataFrame:
        return self._run("SELECT DISTINCT team_id, season_end_year, full_name FROM nba.team_seasons")

    def moneyline_markets(self, cohort_where: str) -> pd.DataFrame:
        return self._run(
            f"""
            SELECT x.nba_game_id, m.condition_id, m.outcomes, m.token_ids
            FROM crosswalk.verified_games AS x
            JOIN polymarket.markets AS m ON m.event_id = x.polymarket_event_id
            WHERE m.market_type = 'moneyline' AND {cohort_where}
            ORDER BY x.nba_game_id, m.condition_id
            """
        )

    def last_prices(self, cohort_where: str, offset_minutes: int, months: list[str]) -> pd.DataFrame:
        if not months or not all(_MONTH_RE.match(m) for m in months):
            raise ValueError("months must be YYYY-MM strings.")
        month_list = ", ".join(f"'{m}'" for m in sorted(months))
        sql = f"""
            SELECT nba_game_id, condition_id, token_id, price_ts, price, fidelity
            FROM (
                SELECT g.nba_game_id, g.condition_id, p.token_id, CAST(p.timestamp_utc AS TIMESTAMPTZ) AS price_ts, p.price, p.fidelity,
                       row_number() OVER (PARTITION BY g.nba_game_id, g.condition_id ORDER BY p.timestamp_utc DESC) AS rn
                FROM (
                    SELECT x.nba_game_id, m.condition_id,
                           x.nba_scheduled_start_utc - INTERVAL {int(offset_minutes)} MINUTE AS cutoff_utc
                    FROM crosswalk.verified_games AS x
                    JOIN polymarket.markets AS m ON m.event_id = x.polymarket_event_id
                    WHERE m.market_type = 'moneyline' AND {cohort_where}
                ) AS g
                JOIN polymarket.prices AS p ON p.condition_id = g.condition_id
                WHERE p.observation_month IN ({month_list})
                  AND CAST(p.timestamp_utc AS TIMESTAMPTZ) <= g.cutoff_utc
                  AND CAST(p.timestamp_utc AS TIMESTAMPTZ) > g.cutoff_utc - INTERVAL {int(config.PRICE_LOOKBACK_MINUTES)} MINUTE
            ) AS ranked
            WHERE rn = 1
            ORDER BY nba_game_id
            """
        return _utc(self._run(sql), "price_ts")

    def game_results(self, cohort_where: str) -> pd.DataFrame:
        return self._run(
            f"""
            SELECT x.nba_game_id, l.win AS home_win
            FROM crosswalk.verified_games AS x
            JOIN nba.team_game_logs AS l ON l.game_id = x.nba_game_id AND l.team_id = x.nba_home_team_id
            WHERE {cohort_where}
            ORDER BY x.nba_game_id
            """
        )

    def closing_lines(self, cohort_where: str) -> pd.DataFrame:
        # Retrospective data. Used only as a benchmark, never as a feature.
        return self._run(
            f"""
            SELECT x.nba_game_id, b.provider, b.close_home_moneyline, b.close_away_moneyline
            FROM crosswalk.verified_games AS x
            JOIN nba.betting_lines AS b ON b.game_id = x.nba_game_id
            WHERE {cohort_where}
            ORDER BY x.nba_game_id, b.provider
            """
        )

    def feature_rows(self, sql: str) -> pd.DataFrame:
        return _utc(self._run(sql), "source_max_ts")

    def recompute_inputs(self, game_ids: list[str], earliest_date: str) -> dict[str, pd.DataFrame]:
        if not all(_ID_RE.match(g) for g in game_ids) or not _DATE_RE.match(earliest_date):
            raise ValueError("Unsafe identifier in recompute inputs.")
        logs = self._run(
            f"""
            SELECT l.team_id, l.game_id, l.game_date, l.season, l.plus_minus, l.off_rating, l.def_rating, l.win
            FROM nba.team_game_logs AS l
            WHERE l.game_date >= DATE '{earliest_date}'
            ORDER BY l.team_id, l.game_date, l.game_id
            """
        )
        logs["game_date"] = pd.to_datetime(logs["game_date"]).dt.tz_localize(None)
        id_list = ", ".join(f"'{g}'" for g in game_ids) or "''"
        injuries = self._run(
            f"""
            SELECT i.game_id, i.team_id, i.player_id, i.report_time, i.canonical_availability_status
            FROM nba.injury_report AS i
            WHERE i.game_id IN ({id_list})
            """
        )
        return {"logs": logs, "injuries": _utc(injuries, "report_time")}

    def temporal_check(self, datasets: list[str], prediction_time: str) -> dict[str, Any]:
        if self.catalog is None:
            from query.research import ResearchCatalog

            self.catalog = ResearchCatalog(storage="gcs")
        return self.catalog.validate_temporal_eligibility(
            datasets=datasets, prediction_time=prediction_time, research_mode="historical"
        )

    def revisions(self) -> dict[str, Any]:
        return dict(self._revisions)
