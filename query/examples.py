"""Runnable research examples.

These statements filter a season, a game, or a month. They are not pregame
or live strategies, and they do not scan an unfiltered fact table on purpose.
"""

from __future__ import annotations

from typing import Any

from query.research import QueryResult, ResearchCatalog

# Opening-night sample cited in the NBA contract. Scheduled tip is not actual tip.
SAMPLE_GAME_ID = "0022400061"
SAMPLE_TEAM_ID = "1610612738"
SAMPLE_SEASON = 2025
SAMPLE_TIP = "2024-10-22 23:30:00+00"

EXAMPLES: tuple[dict[str, str], ...] = (
    {
        "id": "team_performance",
        "title": "A team's historical game log",
        "sql": (
            "SELECT game_id, game_date, team_id, opp_team_id, pts, win "
            "FROM nba.team_game_logs "
            f"WHERE season = {SAMPLE_SEASON} AND team_id = '{SAMPLE_TEAM_ID}' "
            "ORDER BY game_date LIMIT 10"
        ),
    },
    {
        "id": "player_games",
        "title": "Player box scores for one game",
        "sql": (
            "SELECT player_id, game_id, game_date, pts, min "
            "FROM nba.player_game_logs "
            f"WHERE season = {SAMPLE_SEASON} AND game_id = '{SAMPLE_GAME_ID}' "
            "ORDER BY pts DESC LIMIT 10"
        ),
    },
    {
        "id": "injury_before_cutoff",
        "title": "Injury reports published before scheduled tip",
        "sql": (
            "SELECT report_time, game_id, player_id, team_id, status, reason "
            "FROM nba.injury_report "
            f"WHERE season = {SAMPLE_SEASON} AND game_id = '{SAMPLE_GAME_ID}' "
            f"AND report_time < TIMESTAMPTZ '{SAMPLE_TIP}' "
            "ORDER BY report_time LIMIT 20"
        ),
    },
    {
        "id": "play_by_play_clock",
        "title": "Play-by-play in game-clock order",
        "sql": (
            "SELECT game_id, action_id, period, time AS game_clock_seconds, description "
            "FROM nba.game_events "
            f"WHERE season = {SAMPLE_SEASON} AND game_id = '{SAMPLE_GAME_ID}' "
            "ORDER BY action_id LIMIT 15"
        ),
    },
    {
        "id": "rotations",
        "title": "Player stints as elapsed game clock",
        "sql": (
            "SELECT game_id, player_id, in_time, out_time "
            "FROM nba.game_rotations "
            f"WHERE season = {SAMPLE_SEASON} AND game_id = '{SAMPLE_GAME_ID}' "
            "ORDER BY in_time LIMIT 15"
        ),
    },
    {
        "id": "closing_lines",
        "title": "Retrospective closing lines by provider",
        "sql": (
            "SELECT provider, provider_id, open_spread, close_spread, open_total, close_total, "
            "close_home_moneyline, close_away_moneyline "
            "FROM nba.betting_lines "
            f"WHERE season = {SAMPLE_SEASON} AND game_id = '{SAMPLE_GAME_ID}' "
            "ORDER BY provider LIMIT 20"
        ),
    },
    {
        "id": "verified_crosswalk",
        "title": "Verified NBA to Polymarket mappings",
        "sql": (
            "SELECT nba_game_id, polymarket_event_id, polymarket_slug, match_method, "
            "start_time_equal, nba_scheduled_start_utc, polymarket_game_start_time_utc "
            "FROM crosswalk.verified_games "
            f"WHERE nba_game_id = '{SAMPLE_GAME_ID}'"
        ),
    },
    {
        "id": "prices_joined",
        "title": "Polymarket prices joined to one verified game",
        "sql": (
            "SELECT x.nba_game_id, m.market_type, m.question, p.fidelity, p.timestamp_utc, p.price "
            "FROM crosswalk.verified_games AS x "
            "JOIN polymarket.markets AS m ON m.event_id = x.polymarket_event_id "
            "JOIN polymarket.prices AS p ON p.condition_id = m.condition_id "
            f"WHERE x.nba_game_id = '{SAMPLE_GAME_ID}' "
            "AND m.market_type = 'moneyline' "
            "AND p.source_season = '2024-25' "
            "AND p.observation_month = '2024-10' "
            "AND p.fidelity = 'hourly' "
            "ORDER BY p.timestamp_utc LIMIT 10"
        ),
    },
    {
        "id": "rolling_without_future",
        "title": "Rolling points using only earlier games",
        "sql": (
            "SELECT game_date, pts, "
            "avg(pts) OVER (PARTITION BY team_id ORDER BY game_date "
            "ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS prior_avg_pts "
            "FROM nba.team_game_logs "
            f"WHERE season = {SAMPLE_SEASON} AND team_id = '{SAMPLE_TEAM_ID}' "
            "ORDER BY game_date LIMIT 12"
        ),
    },
)


def run_examples(research: ResearchCatalog | None = None) -> list[dict[str, Any]]:
    """Execute the documented examples and return counts, not full row dumps."""

    catalog = research or ResearchCatalog()
    summaries: list[dict[str, Any]] = []
    discovered = catalog.list_datasets()
    summaries.append({
        "id": "discover",
        "title": "Discover datasets",
        "row_count": len(discovered),
        "physical_nba": sum(1 for row in discovered if row.kind == "physical" and row.name.startswith("nba.")),
        "warnings": [],
    })
    described = catalog.describe_dataset("nba.injury_report")
    rules = catalog.get_temporal_rules("nba.injury_report")
    summaries.append({
        "id": "describe_injury",
        "title": "Inspect injury schema and temporal rules",
        "row_count": len(described.columns),
        "warnings": rules["limitations"][:3],
        "publication": rules["timestamp_inventory"].get("report_published_at_utc"),
    })
    for example in EXAMPLES:
        result = catalog.query(example["sql"], research_mode="historical")
        summaries.append(_query_summary(example, result))
    if summaries[-1]["id"] == "rolling_without_future":
        provenance = summaries[-1].get("provenance")
        summaries.append({
            "id": "provenance",
            "title": "Source revisions recorded for the rolling query",
            "row_count": summaries[-1]["row_count"],
            "warnings": summaries[-1]["warnings"],
            "provenance": provenance,
        })
    return summaries


def _query_summary(example: dict[str, str], result: QueryResult) -> dict[str, Any]:
    return {
        "id": example["id"],
        "title": example["title"],
        "row_count": result.row_count,
        "truncated": result.truncated,
        "execution_seconds": result.execution_seconds,
        "warnings": result.temporal_warnings,
        "quality_warnings": result.data_quality_warnings,
        "revisions": result.provenance.source_revisions,
        "provenance": result.provenance.to_dict(),
    }
