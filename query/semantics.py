"""Column meanings for the research access layer.

Dataset identity, row counts, and registered types stay in PostgreSQL.
This module explains columns the catalog stored with a placeholder definition,
and it records which curated copies ``ingestion.nba.curated`` actually writes.
It does not invent timestamps and it does not register a second dataset list.
"""

from __future__ import annotations

import json
from functools import lru_cache
from pathlib import Path
from typing import Any

from query.catalog import ORDER_BOOK_LIMITATION

IDENTIFIER_COLUMNS = frozenset({
    "game_id",
    "team_id",
    "player_id",
    "person_id",
    "provider_id",
    "opp_team_id",
    "home_team_id",
    "away_team_id",
    "bbref_id",
    "espn_athlete_id",
    "espn_event_id",
    "espn_injury_id",
    "condition_id",
    "token_id",
    "event_id",
    "transaction_hash",
    "nba_game_id",
    "nba_home_team_id",
    "nba_away_team_id",
    "polymarket_event_id",
})

COUNT_COLUMNS = frozenset({
    "ast",
    "blk",
    "blka",
    "dreb",
    "fg3a",
    "fg3m",
    "fga",
    "fgm",
    "fta",
    "ftm",
    "oreb",
    "pf",
    "pfd",
    "reb",
    "stl",
    "tov",
})

# Search phrases that must survive even when the physical column is named `time` or `pts`.
CONCEPTS: tuple[dict[str, Any], ...] = (
    {
        "id": "injuries",
        "terms": ("injury", "injuries", "questionable", "doubtful", "probable"),
        "summary": (
            "nba.injury_report is the official report. report_time is publication time, and a row "
            "is available only after that timestamp. A player missing from a report is not recorded "
            "as healthy. nba.player_game_status is a retrospective participation label (played, dnp, "
            "dnd, nwt, inactive), not a pregame injury designation. nba.espn_injuries uses fetched_at "
            "as the collection clock; updated_at is ESPN's edit time and is not interchangeable with it."
        ),
        "datasets": ("nba.injury_report", "nba.espn_injuries", "nba.player_game_status"),
        "columns": ("status", "report_time", "reason", "detail", "fetched_at", "updated_at", "published_at_utc", "collected_at_utc"),
    },
    {
        "id": "points",
        "terms": ("point", "points", "scoring"),
        "summary": "pts is the publisher's point total for that grain. It is a count, not a timestamp and not a market price.",
        "datasets": ("nba.team_game_logs", "nba.player_game_logs", "nba.player_box", "nba.team_box", "nba.game_events"),
        "columns": ("pts",),
    },
    {
        "id": "possessions",
        "terms": ("possession", "possessions"),
        "summary": (
            "poss on NBA game logs is counted from play-by-play, not from the formula "
            "fga + 0.44 * fta + tov - oreb. Do not treat it as interchangeable with another provider's possessions."
        ),
        "datasets": ("nba.team_game_logs", "nba.player_game_logs", "nba.player_season_stats"),
        "columns": ("poss",),
    },
    {
        "id": "turnovers",
        "terms": ("turnover", "turnovers"),
        "summary": "tov is the publisher turnover count. Basketball-Reference turnover totals are a different definition and stay on bbref columns.",
        "datasets": ("nba.team_game_logs", "nba.player_game_logs", "nba.player_box", "nba.team_box"),
        "columns": ("tov", "tm_tov_pct"),
    },
    {
        "id": "game_clock",
        "terms": ("game clock", "game-clock", "game_clock", "elapsed", "play-by-play", "play by play"),
        "summary": (
            "game_events.time and game_rotations.in_time and out_time are elapsed playing-time seconds. "
            "They are not UTC. period and action_id order the events. Do not add the clock to scheduled "
            "tip and do not join these rows directly to Polymarket timestamp_utc."
        ),
        "datasets": ("nba.game_events", "nba.game_rotations"),
        "columns": ("time", "in_time", "out_time", "period", "action_id", "game_clock_elapsed_seconds"),
    },
    {
        "id": "market_probability",
        "terms": ("market probability", "probability", "price", "implied"),
        "summary": (
            "polymarket.prices.price is a sampled price for the first outcome token. It is an observation "
            "at timestamp_utc, not a bid/ask, and missing minutes are not interpolated. "
            + ORDER_BOOK_LIMITATION
        ),
        "datasets": ("polymarket.prices", "polymarket.markets"),
        "columns": ("price", "timestamp_utc", "final_prices", "fidelity", "token_id"),
    },
    {
        "id": "trades",
        "terms": ("trade", "trades", "execution", "fill"),
        "summary": (
            "polymarket.trades rows are executions. timestamp_utc is the trade time. transaction_hash and "
            "the source row identify the print. A trade price is not the sampled price series, and neither "
            "series is proof an order would have filled."
        ),
        "datasets": ("polymarket.trades",),
        "columns": ("timestamp_utc", "price", "size", "side", "transaction_hash", "outcome"),
    },
    {
        "id": "rotations",
        "terms": ("rotation", "rotations", "stint", "lineup"),
        "summary": (
            "nba.game_rotations is one stint per player. in_time and out_time are elapsed game-clock "
            "seconds, not wall-clock timestamps. matches_box_score, when present, is a post-game check."
        ),
        "datasets": ("nba.game_rotations",),
        "columns": ("in_time", "out_time", "player_id", "game_id"),
    },
    {
        "id": "betting_lines",
        "terms": ("betting", "sportsbook", "closing line", "closing lines", "moneyline", "spread", "odds"),
        "summary": (
            "nba.betting_lines keeps provider and provider_id on the row. Open and close have no observation "
            "timestamp. Close is the publisher's close for that provider, not a verified pre-tip print. "
            "Use these rows only as a retrospective comparison."
        ),
        "datasets": ("nba.betting_lines",),
        "columns": ("provider", "provider_id", "close_spread", "open_spread", "close_total", "open_total", "close_home_moneyline", "close_away_moneyline"),
    },
    {
        "id": "efficiency",
        "terms": ("efficiency", "offensive rating", "defensive rating", "net rating", "epm"),
        "summary": (
            "off_rating, def_rating, and net_rating on NBA game logs are the publisher advanced box score "
            "and are not rescaled. EPM, OpenRAPM, and Cleaning the Glass ratings are points per 100 "
            "possessions from their own definitions. Season-level ratings are retrospective."
        ),
        "datasets": ("nba.team_game_logs", "nba.player_game_logs", "nba.epm", "nba.openrapm", "nba.ctg_team_summary"),
        "columns": ("off_rating", "def_rating", "net_rating", "pace", "rating", "o_rating", "d_rating"),
    },
)

_SPECIFIC: dict[tuple[str, str], dict[str, str]] = {
    ("nba_schedule", "start_time"): {
        "definition": "Scheduled tip-off stored as timestamptz. This is not actual tip-off. The curated copy is scheduled_start_utc and is the same instant, not a new measurement.",
        "unit": None,
        "timestamp_role": "scheduled_start_time_utc",
    },
    ("nba_schedule", "game_date"): {
        "definition": "US Eastern calendar date of the game. It has no time of day. A west-coast tip can fall on the next UTC date. Do not invent midnight UTC from this date.",
        "unit": None,
        "timestamp_role": None,
    },
    ("nba_schedule", "status"): {
        "definition": "Schedule status vocabulary: scheduled, in_progress, final. A later snapshot's status is not the status known before tip.",
        "unit": None,
        "timestamp_role": None,
    },
    ("nba_injury_report", "report_time"): {
        "definition": "Publication time of the official injury report. The report is temporally available only after this timestamp. The curated copy is published_at_utc. Absence from a report does not mean the player is healthy.",
        "unit": None,
        "timestamp_role": "report_published_at_utc",
    },
    ("nba_injury_report", "status"): {
        "definition": "Official report status: Out, Doubtful, Questionable, Probable, or Available. This vocabulary is not the player_game_status or ESPN injury vocabulary.",
        "unit": None,
        "timestamp_role": None,
    },
    ("nba_injury_report", "game_date"): {
        "definition": "US Eastern calendar date of the game the report lists. Not a publication timestamp.",
        "unit": None,
        "timestamp_role": None,
    },
    ("nba_game_events", "time"): {
        "definition": "Elapsed game-clock seconds from the start of playing time. 720 is one quarter and 2880 is the end of regulation. This is not UTC and must not be added to scheduled tip or aligned to Polymarket observations. The curated copy is game_clock_elapsed_seconds.",
        "unit": "elapsed_game_clock_seconds",
        "timestamp_role": "game_clock_seconds",
    },
    ("nba_game_events", "period"): {
        "definition": "Period number. 1-4 are regulation. 5 is the first overtime. This is not a timestamp.",
        "unit": None,
        "timestamp_role": "period",
    },
    ("nba_game_events", "action_id"): {
        "definition": "Publisher action identifier. Together with game_id it orders the play. It is not a UTC timestamp.",
        "unit": None,
        "timestamp_role": "action_id",
    },
    ("nba_game_rotations", "in_time"): {
        "definition": "Elapsed game-clock seconds when the player entered. Not a wall-clock timestamp and not UTC.",
        "unit": "elapsed_game_clock_seconds",
        "timestamp_role": "game_clock_seconds",
    },
    ("nba_game_rotations", "out_time"): {
        "definition": "Elapsed game-clock seconds when the player left. Not a wall-clock timestamp and not UTC.",
        "unit": "elapsed_game_clock_seconds",
        "timestamp_role": "game_clock_seconds",
    },
    ("nba_player_game_status", "status"): {
        "definition": "Retrospective participation label: played, dnp, dnd, nwt, or inactive. It is not a pregame injury designation and it has no publication timestamp.",
        "unit": None,
        "timestamp_role": None,
    },
    ("nba_betting_lines", "provider"): {
        "definition": "Sportsbook or archive name. Keep it with provider_id. Providers are not interchangeable closes.",
        "unit": None,
        "timestamp_role": None,
    },
    ("nba_betting_lines", "provider_id"): {
        "definition": "Provider key stored as text, including non-numeric keys such as sbr and odds_api_consensus. Do not cast it.",
        "unit": None,
        "timestamp_role": None,
    },
    ("nba_betting_lines", "close_spread"): {
        "definition": "Publisher closing spread in points, home-team oriented. No observation timestamp is stored. Not a verified pre-tip print.",
        "unit": "points",
        "timestamp_role": None,
    },
    ("nba_betting_lines", "close_total"): {
        "definition": "Publisher closing total in points. No observation timestamp is stored.",
        "unit": "points",
        "timestamp_role": None,
    },
    ("nba_espn_injuries", "fetched_at"): {
        "definition": "When this catalog fetched the ESPN injury row. Availability is this collection time, which can be later than updated_at. The curated copy is collected_at_utc.",
        "unit": None,
        "timestamp_role": "source_fetched_at_utc",
    },
    ("nba_espn_injuries", "updated_at"): {
        "definition": "ESPN edit time of the injury entry. It is not the catalog availability clock. The curated copy is published_at_utc and still does not replace fetched_at.",
        "unit": None,
        "timestamp_role": "report_published_at_utc",
    },
    ("nba_team_game_logs", "poss"): {
        "definition": "Possessions counted from play-by-play. Not the estimate fga + 0.44 * fta + tov - oreb.",
        "unit": "possessions",
        "timestamp_role": None,
    },
    ("nba_player_game_logs", "poss"): {
        "definition": "Possessions counted from play-by-play for the player. Not an estimated possession formula.",
        "unit": "possessions",
        "timestamp_role": None,
    },
    ("nba_team_game_logs", "min"): {
        "definition": "Minutes played in the box score. A duration, not a game-clock reading and not UTC.",
        "unit": "minutes",
        "timestamp_role": None,
    },
    ("nba_player_game_logs", "min"): {
        "definition": "Minutes played in the box score. A duration, not a game-clock reading and not UTC.",
        "unit": "minutes",
        "timestamp_role": None,
    },
    ("nba_players", "player_id"): {
        "definition": "NBA person id stored as text. The players table keeps the latest name only, not a name history.",
        "unit": None,
        "timestamp_role": None,
    },
}

_IDENTIFIER_TEXT = {
    "game_id": "NBA game id stored as text, including leading zeros. Do not cast it to a number.",
    "team_id": "NBA franchise id stored as text. It is not an abbreviation.",
    "player_id": "NBA person id stored as text. Width varies. Do not pad or cast it.",
    "person_id": "Publisher actor id stored as text. It is not copied into player_id. It can be a player, a coach, or null.",
    "provider_id": "Sportsbook or archive key stored as text. Do not cast it.",
    "opp_team_id": "Opponent franchise id stored as text.",
    "home_team_id": "Home franchise id stored as text. On games, a neutral site can leave this null. schedule.home_team_id is the designated home team.",
    "away_team_id": "Away franchise id stored as text.",
    "condition_id": "Polymarket condition id stored as text.",
    "token_id": "Polymarket outcome token id stored as text. Prices are the first outcome token only.",
    "event_id": "Polymarket event id stored as text.",
    "transaction_hash": "Trade transaction hash stored as text. It is not unique by itself across the whole table; keep the source row with it.",
}

_POLYMARKET_COLUMNS: dict[str, list[dict[str, Any]]] = {
    "polymarket.prices": [
        {"column_name": "source_row_number", "sql_type": "int64", "nullable": False, "temporal_class": None, "definition": "0-based index in the source season file.", "unit": None, "timestamp_role": None, "origin": "source"},
        {"column_name": "condition_id", "sql_type": "string", "nullable": True, "temporal_class": None, "definition": _IDENTIFIER_TEXT["condition_id"], "unit": None, "timestamp_role": None, "origin": "source"},
        {"column_name": "token_id", "sql_type": "string", "nullable": True, "temporal_class": None, "definition": _IDENTIFIER_TEXT["token_id"], "unit": None, "timestamp_role": None, "origin": "source"},
        {"column_name": "fidelity", "sql_type": "string", "nullable": True, "temporal_class": None, "definition": "Sample spacing of this price print, minute or hourly. Gaps are not filled.", "unit": None, "timestamp_role": None, "origin": "source"},
        {"column_name": "timestamp_utc", "sql_type": "timestamp[ns, tz=UTC]", "nullable": True, "temporal_class": "actual_event_time", "definition": "UTC time the price was observed. Do not interpolate a missing observation. This is market_timestamp_utc.", "unit": None, "timestamp_role": "market_timestamp_utc", "origin": "source"},
        {"column_name": "price", "sql_type": "double", "nullable": True, "temporal_class": None, "definition": "Sampled price of the first outcome token. Not a full order book and not evidence an order would have filled.", "unit": "outcome_token_price", "timestamp_role": None, "origin": "source"},
        {"column_name": "source_season", "sql_type": "string", "nullable": True, "temporal_class": None, "definition": "Hive partition, Polymarket season label such as 2024-25.", "unit": None, "timestamp_role": None, "origin": "hive"},
        {"column_name": "observation_month", "sql_type": "string", "nullable": True, "temporal_class": None, "definition": "Hive month of timestamp_utc, exposed as observation_month. The directory name is month.", "unit": None, "timestamp_role": None, "origin": "hive"},
        {"column_name": "source_revision", "sql_type": "string", "nullable": False, "temporal_class": None, "definition": "Pinned lake revision added by the view. It is not stored on every Parquet row.", "unit": None, "timestamp_role": None, "origin": "view"},
    ],
    "polymarket.trades": [
        {"column_name": "source_row_number", "sql_type": "int64", "nullable": False, "temporal_class": None, "definition": "0-based index in the source season file.", "unit": None, "timestamp_role": None, "origin": "source"},
        {"column_name": "transaction_hash", "sql_type": "string", "nullable": True, "temporal_class": None, "definition": _IDENTIFIER_TEXT["transaction_hash"], "unit": None, "timestamp_role": None, "origin": "source"},
        {"column_name": "condition_id", "sql_type": "string", "nullable": True, "temporal_class": None, "definition": _IDENTIFIER_TEXT["condition_id"], "unit": None, "timestamp_role": None, "origin": "source"},
        {"column_name": "token_id", "sql_type": "string", "nullable": True, "temporal_class": None, "definition": "Outcome token id stored as text.", "unit": None, "timestamp_role": None, "origin": "source"},
        {"column_name": "outcome", "sql_type": "string", "nullable": True, "temporal_class": None, "definition": "Outcome label on the trade.", "unit": None, "timestamp_role": None, "origin": "source"},
        {"column_name": "outcome_index", "sql_type": "int64", "nullable": True, "temporal_class": None, "definition": "Index of the outcome token in the market.", "unit": None, "timestamp_role": None, "origin": "source"},
        {"column_name": "side", "sql_type": "string", "nullable": True, "temporal_class": None, "definition": "Trade side as published.", "unit": None, "timestamp_role": None, "origin": "source"},
        {"column_name": "price", "sql_type": "double", "nullable": True, "temporal_class": None, "definition": "Execution price of this trade. Not the sampled price series.", "unit": "outcome_token_price", "timestamp_role": None, "origin": "source"},
        {"column_name": "size", "sql_type": "double", "nullable": True, "temporal_class": None, "definition": "Trade size as published.", "unit": "shares", "timestamp_role": None, "origin": "source"},
        {"column_name": "wallet", "sql_type": "string", "nullable": True, "temporal_class": None, "definition": "Wallet id as published. It is not a TradeLab credential.", "unit": None, "timestamp_role": None, "origin": "source"},
        {"column_name": "timestamp_utc", "sql_type": "timestamp[ns, tz=UTC]", "nullable": True, "temporal_class": "actual_event_time", "definition": "UTC execution time of the trade. This is trade_timestamp_utc. Original identifiers stay on the row.", "unit": None, "timestamp_role": "trade_timestamp_utc", "origin": "source"},
        {"column_name": "source_season", "sql_type": "string", "nullable": True, "temporal_class": None, "definition": "Hive partition, Polymarket season label.", "unit": None, "timestamp_role": None, "origin": "hive"},
        {"column_name": "observation_month", "sql_type": "string", "nullable": True, "temporal_class": None, "definition": "Hive month of timestamp_utc, exposed as observation_month.", "unit": None, "timestamp_role": None, "origin": "hive"},
        {"column_name": "source_revision", "sql_type": "string", "nullable": False, "temporal_class": None, "definition": "Pinned lake revision added by the view.", "unit": None, "timestamp_role": None, "origin": "view"},
    ],
}

_RELATIONSHIP_NOTES = {
    "game_id": "Documented join to nba.games.game_id for played games and nba.schedule.game_id for scheduled games. Text, not a database-enforced foreign key on the Parquet file.",
    "team_id": "Documented join to nba.team_seasons.team_id within the same season. Text.",
    "player_id": "Documented join to nba.players.player_id. Text.",
    "condition_id": "Documented join from polymarket.prices and polymarket.trades to polymarket.markets.condition_id.",
    "event_id": "Documented join from polymarket.markets.event_id to polymarket.events.event_id and crosswalk.game_mappings.polymarket_event_id.",
    "nba_game_id": "NBA game id on the crosswalk. Text. High-confidence rows are one-to-one with polymarket_event_id.",
    "polymarket_event_id": "Polymarket event id on the crosswalk. Text. Ambiguous events are not in the verified view.",
}

# temporal_eligibility values that are retrospective descriptions rather than lagged features.
RETROSPECTIVE_ELIGIBILITY = frozenset({
    "retrospective_season_aggregate",
    "retrospective_lines_no_availability_clock",
    "no_publication_timestamp",
    "retrospective_single_scrape_date",
    "retrospective_season_snapshot",
    "retrospective_snapshot_dates_only",
    "retrospective_refit_single_built_date",
    "postgame_label_not_pregame_status",
    "derived_view_not_a_source_file",
})

# Registered historical_performance may say allowed, but these still cannot be prediction features.
PREDICTION_FEATURE_BLOCKED = frozenset({
    "retrospective_season_aggregate",
    "retrospective_lines_no_availability_clock",
    "no_publication_timestamp",
    "retrospective_single_scrape_date",
    "retrospective_season_snapshot",
    "retrospective_snapshot_dates_only",
    "retrospective_refit_single_built_date",
    "postgame_label_not_pregame_status",
    "derived_view_not_a_source_file",
    "no_price_window_overlap",
})


def logical_name(dataset_name: str) -> str:
    """``nba_team_game_logs`` to ``nba.team_game_logs``."""

    if dataset_name.startswith("nba_"):
        return "nba." + dataset_name[4:]
    if dataset_name == "polymarket_nba_prices":
        return "polymarket.prices"
    if dataset_name == "polymarket_nba_trades":
        return "polymarket.trades"
    return dataset_name


def resolve_name(name: str) -> str:
    """Accept logical names, registry names, and the original Polymarket view names."""

    text = name.strip()
    aliases = {
        "prices": "polymarket.prices",
        "trades": "polymarket.trades",
        "events": "polymarket.events",
        "markets": "polymarket.markets",
        "polymarket_nba_prices": "polymarket.prices",
        "polymarket_nba_trades": "polymarket.trades",
        "polymarket_nba_events": "polymarket.events",
        "polymarket_nba_markets": "polymarket.markets",
        "crosswalk": "crosswalk.game_mappings",
        "crosswalk.verified_games": "crosswalk.game_mappings",
        "nba_game_crosswalk": "crosswalk.game_mappings",
    }
    if text in aliases:
        return aliases[text]
    if text.startswith("raw_nba_"):
        return "nba.raw_" + text[len("raw_nba_"):]
    if text.startswith("nba.raw_"):
        return text
    if text.startswith("nba_"):
        return logical_name(text)
    return text


SOURCE_FIELD_ONLY = "source_field_only"
DOCUMENTED = "documented"
DOCUMENTED_BY_RULE = "documented_by_rule"
UNDOCUMENTED = "undocumented"

_SRC_SPECIFIC = "query/semantics.py _SPECIFIC: ingestion contract sections 5-6 and the overlap audit"
_SRC_IDENTIFIER = "ingestion contract section 3: identifiers are stored as text"
_SRC_CLASS = "ingestion contract section 5: timestamp class registered in raw.dataset_columns.temporal_class"
_SRC_UNIT = "ingestion contract section 3: counting and advanced stats are preserved without rescaling"
_SRC_NONE = "none: no publisher definition for this column is held in the repository"


def _card(definition: str, unit: str | None, role: str | None, status: str, source: str) -> dict[str, Any]:
    return {
        "definition": definition,
        "unit": unit,
        "timestamp_role": role,
        "definition_status": status,
        "definition_source": source,
    }


def _rule_card(
    dataset_name: str,
    column_name: str,
    sql_type: str,
    temporal_class: str | None,
) -> dict[str, Any]:
    specific = _SPECIFIC.get((dataset_name, column_name))
    if specific:
        return _card(specific["definition"], specific.get("unit"), specific.get("timestamp_role"), DOCUMENTED, _SRC_SPECIFIC)
    if column_name in _IDENTIFIER_TEXT:
        return _card(_IDENTIFIER_TEXT[column_name], None, None, DOCUMENTED_BY_RULE, _SRC_IDENTIFIER)
    if column_name in IDENTIFIER_COLUMNS:
        return _card(f"{column_name} is an identifier stored as text. Do not cast it.", None, None, DOCUMENTED_BY_RULE, _SRC_IDENTIFIER)
    if temporal_class == "game_clock_elapsed":
        return _card(
            f"{column_name} is elapsed game-clock seconds, not a UTC timestamp. Do not add it to scheduled tip.",
            "elapsed_game_clock_seconds", "game_clock_seconds", DOCUMENTED_BY_RULE, _SRC_CLASS,
        )
    if temporal_class == "scheduled_time":
        return _card(f"{column_name} is a scheduled time. It is not actual tip-off.", None, "scheduled_start_time_utc", DOCUMENTED_BY_RULE, _SRC_CLASS)
    if temporal_class == "publication_time":
        return _card(
            f"{column_name} is a publication time. The fact is available only after this timestamp.",
            None, "report_published_at_utc", DOCUMENTED_BY_RULE, _SRC_CLASS,
        )
    if temporal_class == "collection_time":
        return _card(
            f"{column_name} is when the source payload was fetched. It can be later than the event it describes.",
            None, "source_fetched_at_utc", DOCUMENTED_BY_RULE, _SRC_CLASS,
        )
    if temporal_class == "calendar_date":
        return _card(
            f"{column_name} is a civil date with no time of day. Do not invent a UTC midnight from it.",
            None, None, DOCUMENTED_BY_RULE, _SRC_CLASS,
        )
    if temporal_class == "retrospective":
        return _card(
            f"{column_name} is a retrospective value. It is not an observation time for the games it describes.",
            None, None, DOCUMENTED_BY_RULE, _SRC_CLASS,
        )
    if temporal_class == "ingested_time":
        return _card(
            f"{column_name} is when TradeLab registered the revision. It is not when the source observed the row.",
            None, "ingested_at_utc", DOCUMENTED_BY_RULE, _SRC_CLASS,
        )
    if column_name == "pts":
        return _card("Points scored, publisher count, not rescaled.", "points", None, DOCUMENTED_BY_RULE, _SRC_UNIT)
    if column_name in COUNT_COLUMNS:
        return _card(
            f"Publisher counting statistic {column_name}, preserved without rescaling. The repository does not spell out the long name.",
            "count", None, DOCUMENTED_BY_RULE, _SRC_UNIT,
        )
    if column_name in {"off_rating", "def_rating", "net_rating", "e_off_rating", "e_def_rating", "e_net_rating"}:
        return _card(
            f"{column_name} is the publisher advanced box score value, unscaled. The dictionary does not state fraction versus percent. Do not rescale.",
            "nba_advanced_box_score", None, DOCUMENTED_BY_RULE, _SRC_UNIT,
        )
    if column_name == "season":
        return _card(
            "Publisher season end year. 2026 means the 2025-26 season. The curated copy season_end_year is this same integer. season_label is the text label and is null when season is null.",
            "season_end_year", None, DOCUMENTED_BY_RULE, "ingestion contract section 3: season is the publisher end year",
        )
    if column_name.endswith("_pct") or column_name in {"efg_pct", "ts_pct", "pie", "pace", "usg_pct"}:
        return _card(
            f"Publisher rate {column_name}, preserved without rescaling. Units are not standardized across providers and the scale is not stated in the repository.",
            "publisher_rate", None, DOCUMENTED_BY_RULE, _SRC_UNIT,
        )
    return _card(
        f"Undocumented in source. The repository holds no publisher definition for {column_name} ({sql_type}). "
        "Preserved as published, not rescaled or retyped.",
        None, None, UNDOCUMENTED, _SRC_NONE,
    )


_DICTIONARY_PATH = Path(__file__).resolve().parents[2] / "docs" / "data_sources" / "nba_publisher_column_definitions.json"


@lru_cache(maxsize=1)
def _publisher_dictionary() -> dict[str, Any]:
    """Publisher column descriptions parsed from DATA_DICTIONARY.md at the pinned commit."""

    try:
        return json.loads(_DICTIONARY_PATH.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {"datasets": {}, "commit": None}


def publisher_entry(dataset_name: str, column_name: str) -> dict[str, Any] | None:
    """The publisher's own description of a column, or None when the dictionary has none."""

    source = dataset_name[4:] if dataset_name.startswith("nba_") else dataset_name
    if source.startswith("player_season_stats_per_"):
        source = "player_season_stats"
    return _publisher_dictionary().get("datasets", {}).get(source, {}).get(column_name)


def definition_for(
    dataset_name: str,
    column_name: str,
    sql_type: str,
    temporal_class: str | None,
) -> dict[str, Any]:
    """Meaning of one registered column.

    ``definition_status``: ``documented`` (a specific statement or the publisher's own
    description), ``documented_by_rule`` (a rule for the column class such as identifier
    text or a clock class), ``source_field_only`` (the publisher only names the ESPN field
    it came from), or ``undocumented``. An undocumented column says so and is not given an
    invented meaning. ``registered_definition`` stays in the caller.
    """

    rule = _rule_card(dataset_name, column_name, sql_type, temporal_class)
    entry = publisher_entry(dataset_name, column_name)
    if entry is None:
        return rule
    commit = str(_publisher_dictionary().get("commit") or "")[:12]
    cite = f"publisher DATA_DICTIONARY.md @ {commit} ({dataset_name})"
    text = str(entry.get("description") or "").strip()
    if rule["definition_source"] == _SRC_SPECIFIC:
        rule["definition"] = f"{rule['definition']} Publisher: {text}" if text and not entry.get("source_field_only") else rule["definition"]
        rule["definition_source"] = _SRC_SPECIFIC + "; " + cite
        return rule
    if entry.get("source_field_only"):
        if rule["definition_status"] == UNDOCUMENTED:
            return _card(text, None, None, SOURCE_FIELD_ONLY, cite)
        rule["definition"] = f"{rule['definition']} {text}"
        rule["definition_source"] = rule["definition_source"] + "; " + cite
        return rule
    if rule["definition_status"] == UNDOCUMENTED:
        return _card(text if text.endswith((".", "!", "?")) else text + ".", None, None, DOCUMENTED, cite)
    return _card(
        (text if text.endswith((".", "!", "?")) else text + ".") + " " + rule["definition"],
        rule["unit"], rule["timestamp_role"], DOCUMENTED, cite + "; " + rule["definition_source"],
    )


def curated_additions(source_dataset: str, source_columns: set[str]) -> list[dict[str, Any]]:
    """Columns ``curate_table`` appends. Copies are not new measurements.

    Game-clock copies stay elapsed seconds. No actual tip-off is created.
    """

    added: list[dict[str, Any]] = []

    def add(name: str, sql_type: str, definition: str, role: str | None = None, source: str | None = None) -> None:
        added.append({
            "column_name": name,
            "sql_type": sql_type,
            "nullable": True,
            "temporal_class": None,
            "definition": definition,
            "unit": "elapsed_game_clock_seconds" if role == "game_clock_seconds" else None,
            "timestamp_role": role,
            "origin": "curated",
            "copied_from": source,
            "is_primary_key": False,
            "registered_definition": None,
        })

    if "season" in source_columns:
        add(
            "season_end_year",
            "int32",
            "Copy of season. The end year is not a new field and is not a timestamp.",
            source="season",
        )
        add(
            "season_label",
            "string",
            "Text label from season, such as 2025-26. Null when season is null. Not a timestamp.",
            source="season",
        )
    if source_dataset == "schedule" and "start_time" in source_columns:
        add(
            "scheduled_start_utc",
            "timestamp[us, tz=UTC]",
            "Copy of start_time. Scheduled tip, not actual tip-off.",
            role="scheduled_start_time_utc",
            source="start_time",
        )
    if source_dataset == "schedule" and "home_team_id" in source_columns:
        add(
            "designated_home_team_id",
            "string",
            "Copy of schedule.home_team_id. Not backfilled onto games.",
            source="home_team_id",
        )
    if source_dataset == "game_events" and "time" in source_columns:
        add(
            "game_clock_elapsed_seconds",
            "double",
            "Copy of time. Still elapsed game-clock seconds, not UTC.",
            role="game_clock_seconds",
            source="time",
        )
    if source_dataset == "injury_report" and "report_time" in source_columns:
        add(
            "published_at_utc",
            "timestamp[us, tz=UTC]",
            "Copy of report_time. Publication time, not a manufactured availability clock.",
            role="report_published_at_utc",
            source="report_time",
        )
    if source_dataset == "injury_report" and "status" in source_columns:
        add(
            "canonical_availability_status",
            "string",
            "Mapped from status (Out to OUT, and the same for Doubtful, Questionable, Probable, Available). Unknown values stay UNKNOWN. The source status column is unchanged.",
            source="status",
        )
    if source_dataset == "espn_injuries" and "fetched_at" in source_columns:
        add(
            "collected_at_utc",
            "timestamp[us, tz=UTC]",
            "Copy of fetched_at. Collection time, which can be later than updated_at.",
            role="source_fetched_at_utc",
            source="fetched_at",
        )
    if source_dataset == "espn_injuries" and "updated_at" in source_columns:
        add(
            "published_at_utc",
            "timestamp[us, tz=UTC]",
            "Copy of updated_at. ESPN edit time. Availability for this dataset remains fetched_at.",
            role="report_published_at_utc",
            source="updated_at",
        )
    add("source_revision", "string", "Source revision written on the curated file. Constant for the revision.", source=None)
    add("source_dataset", "string", "Source dataset name written on the curated file.", source=None)
    add("source_file", "string", "Source object name written on the curated file.", source=None)
    add("source_row_number", "int64", "0-based row number inside that curated file.", source=None)
    add(
        "curated_revision",
        "string",
        "Curated revision added by the DuckDB view. It is not a source timestamp.",
        source=None,
    )
    for column in added:
        if column["column_name"] == "curated_revision":
            column["origin"] = "view"
            column["nullable"] = False
    return added


def relationship_note(column_name: str) -> str | None:
    return _RELATIONSHIP_NOTES.get(column_name)


def polymarket_columns(logical: str) -> list[dict[str, Any]]:
    return [dict(column) for column in _POLYMARKET_COLUMNS.get(logical, [])]


def timestamp_inventory(column_names: set[str], logical: str) -> dict[str, str]:
    """Which canonical clocks exist. Missing clocks stay missing."""

    inventory = {
        "market_timestamp_utc": "not present",
        "trade_timestamp_utc": "not present",
        "scheduled_start_time_utc": "not present",
        "actual_start_time_utc": "not present; not manufactured from the schedule or the game clock",
        "report_published_at_utc": "not present",
        "source_fetched_at_utc": "not present",
        "available_at_utc": "not a separate column; use the publication or collection clock when one exists",
        "ingested_at_utc": "dataset manifest only (raw.lake_datasets.imported_at), not a fact-row timestamp",
        "game_clock_seconds": "not present",
        "period": "not present",
        "action_id": "not present",
    }
    if logical == "polymarket.prices" or "timestamp_utc" in column_names and logical == "polymarket.prices":
        inventory["market_timestamp_utc"] = "timestamp_utc, observed UTC, not interpolated"
    if logical == "polymarket.trades":
        inventory["trade_timestamp_utc"] = "timestamp_utc, execution time"
    if "start_time" in column_names or "scheduled_start_utc" in column_names:
        inventory["scheduled_start_time_utc"] = "start_time, copied to scheduled_start_utc on the curated schedule"
    if logical == "polymarket.markets":
        inventory["scheduled_start_time_utc"] = "game_start_time_utc as Polymarket published it; original text is game_start_time. Not NBA actual tip-off."
    if logical == "polymarket.events":
        inventory["scheduled_start_time_utc"] = "start_date_utc is the event-record start, not tip-off"
    if "report_time" in column_names or (logical == "nba.injury_report" and "published_at_utc" in column_names):
        inventory["report_published_at_utc"] = "report_time, copied to published_at_utc"
        inventory["available_at_utc"] = "same instant as report_time; there is no second availability column"
    if "fetched_at" in column_names:
        inventory["source_fetched_at_utc"] = "fetched_at, copied to collected_at_utc"
        inventory["available_at_utc"] = "fetched_at, which can be later than updated_at"
    if "time" in column_names and logical == "nba.game_events":
        inventory["game_clock_seconds"] = "time, copied to game_clock_elapsed_seconds; not UTC"
    if "in_time" in column_names or "out_time" in column_names:
        inventory["game_clock_seconds"] = "in_time and out_time are elapsed seconds; not UTC; no curated wall-clock copy"
    if "period" in column_names:
        inventory["period"] = "period integer, not a timestamp"
    if "action_id" in column_names:
        inventory["action_id"] = "action_id, event order, not a timestamp"
    return inventory


def concept_matches(query: str) -> list[dict[str, Any]]:
    lowered = query.lower()
    hits = []
    for concept in CONCEPTS:
        if any(term in lowered for term in concept["terms"]):
            hits.append(concept)
    return hits
