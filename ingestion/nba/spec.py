"""Dataset inventory, license decision, and temporal eligibility.

License status is the user decision of 2026-12-12. It does not set data
quality and it does not approve pregame or live prediction.
"""

from __future__ import annotations

import hashlib
import json
from typing import Any

LICENSE_STATUS = "approved"
LICENSE_DECISION_ON = "2026-12-12"
LICENSE_DECISION_NOTE = (
    "User confirmed on 2026-12-12 that every in-scope physical NBA dataset from "
    "the llimllib/nba_data publisher catalog is license_status approved for "
    "TradeLab storage and research licensing. This decision does not set "
    "data_quality_status, does not approve pregame or live prediction, and does "
    "not treat game-clock time as UTC or retrospective betting lines as pregame."
)

CURATED_TRANSFORM = "nba-curated-v1"
PUBLISHER_BASE = "https://basketball-data.billmill.org/nba"
METADATA_URL = f"{PUBLISHER_BASE}/metadata.json"
DUCKDB_URL = f"{PUBLISHER_BASE}/nba.duckdb"
GITHUB_REPO = "llimllib/nba_data"

BUCKET = "tradelab-data-lake"
PRICE_WINDOW_START = "2023-12-18"
PRICE_WINDOW_END = "2026-10-08"
POLYMARKET_REVISION = "a093af1820a6050f6d9c02f0282b56ca52b9acad"
CROSSWALK_AUDIT_ID = "overlap-2026-12-12"
# Set A and set B are both this size. They are not the same events.
CROSSWALK_SET_SIZE = 2733
# One-to-one equal scheduled starts after holding out ambiguous pairs.
# Do not raise this to CROSSWALK_SET_SIZE.
VERIFIED_CROSSWALK_COUNT = 2727
# Older name used for set B's published size. The verified cohort is VERIFIED_CROSSWALK_COUNT.
HIGH_CONFIDENCE_EXPECTED = VERIFIED_CROSSWALK_COUNT
CROSSWALK_RECONCILIATION = {
    "pair_slug_matched_events": 2762,
    "set_a_in_window_pair_slug": 2733,
    "set_b_exact_scheduled_start": 2733,
    "intersection": 2704,
    "only_a": 29,
    "only_b": 29,
    "high_confidence": 2727,
    "high_confidence_events": 2727,
    "high_confidence_games": 2727,
    "rejected_ambiguous": 6,
}
INJURY_GAMES_NOT_IN_GAMES = tuple(f"0022600{number}" for number in range(341, 355))

DERIVED_VIEWS = (
    "player_season_stats_per_game",
    "player_season_stats_per_36",
    "player_season_stats_per_100",
)

EXCLUSIONS = (
    {
        "name": "ncaam",
        "reason": "Men's college basketball is a separate publisher catalog. Out of scope for this NBA lake. The exclusion is scope, not license.",
    },
    {
        "name": "player_season_stats_per_game",
        "reason": "Derived SQL view over player_season_stats. Not a separate physical source file.",
    },
    {
        "name": "player_season_stats_per_36",
        "reason": "Derived SQL view over player_season_stats. Not a separate physical source file.",
    },
    {
        "name": "player_season_stats_per_100",
        "reason": "Derived SQL view over player_season_stats. Not a separate physical source file.",
    },
    {
        "name": "metadata",
        "reason": "Publisher catalog table. Preserved as a snapshot, not registered as a fact dataset and not invented as a season Parquet.",
    },
)

# Orphans the dictionary already names. Any other orphan fails the referential gate.
SCHEDULE_NOT_IN_GAMES = frozenset({"0011300114", "0011600107"})
SCHEDULE_OMITTED_GAME = "0011600008"

GAME_ID_PREFIX = {
    "001": "preseason",
    "002": "regular_season",
    "003": "all_star",
    "004": "playoffs",
    "005": "play_in",
    "006": "cup_final",
}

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
    "num",
})

INJURY_STATUS = {
    "Out": "OUT",
    "Doubtful": "DOUBTFUL",
    "Questionable": "QUESTIONABLE",
    "Probable": "PROBABLE",
    "Available": "AVAILABLE",
}

STATUS_VOCAB = {
    "injury_report": frozenset({"Out", "Doubtful", "Questionable", "Probable", "Available"}),
    "player_game_status": frozenset({"played", "dnp", "dnd", "nwt", "inactive"}),
    "espn_injuries": frozenset({"out", "day_to_day", "suspension"}),
    "schedule": frozenset({"scheduled", "in_progress", "final"}),
}

QUALITY_GATES = (
    "source_checksum",
    "row_count",
    "schema_type",
    "primary_key_uniqueness",
    "identifier_referential",
    "season_date_coverage",
    "null_missing",
    "value_range_unit",
    "duplicate_fanout",
    "source_curated_reconciliation",
    "known_gaps_documented",
)

ALL_GATES = QUALITY_GATES + (
    "licensing",
    "temporal_semantics_registered",
    "crosswalk_reconciliation",
)

TEMPORAL_BY_COLUMN = {
    "game_date": "calendar_date",
    "start_time": "scheduled_time",
    "time": "game_clock_elapsed",
    "in_time": "game_clock_elapsed",
    "out_time": "game_clock_elapsed",
    "report_time": "publication_time",
    "fetched_at": "collection_time",
    "updated_at": "publication_time",
    "return_date": "calendar_date",
    "through_date": "calendar_date",
}

AS_OF_CLASS = {
    "ctg_team_summary": "retrospective",
    "espn_injuries": "calendar_date",
    "rosters_daily": "calendar_date",
    "epm_daily": "calendar_date",
    "epm_predictive": "calendar_date",
    "epm_predictive_daily": "calendar_date",
    "team_epm": "calendar_date",
    "team_epm_daily": "calendar_date",
}

BUILT_CLASS = {
    "openrapm": "retrospective",
    "team_openrapm": "publication_time",
    "team_openrapm_daily": "publication_time",
}


def season_label(season_end_year: int) -> str:
    """Polymarket-style label. 2026 -> 2025-26. Does not invent a label for null."""

    return f"{season_end_year - 1}-{season_end_year % 100:02d}"


def temporal_class(dataset: str, column: str) -> str | None:
    if column == "as_of_date":
        return AS_OF_CLASS.get(dataset)
    if column == "built":
        return BUILT_CLASS.get(dataset)
    return TEMPORAL_BY_COLUMN.get(column)


def _use(
    allowed: bool,
    lag_rule: str,
    predicate_sql: str | None = None,
) -> dict[str, Any]:
    if allowed and not predicate_sql:
        raise ValueError("An allowed use needs a predicate.")
    return {
        "allowed": allowed,
        "predicate_sql": predicate_sql,
        "lag_rule": lag_rule,
    }


def _uses(
    *,
    pregame: dict[str, Any],
    historical: dict[str, Any],
    postgame: dict[str, Any],
    sportsbook: dict[str, Any] | None = None,
) -> dict[str, dict[str, Any]]:
    live = _use(
        False,
        "No column is an actual event time. Game-clock seconds are not UTC and are not added to scheduled tip.",
    )
    return {
        "pregame_prediction": pregame,
        "live_prediction": live,
        "postgame_analysis": postgame,
        "historical_performance": historical,
        "sportsbook_comparison": sportsbook
        or _use(False, "This dataset is not a sportsbook line."),
    }


NOT_PREGAME = _use(
    False,
    "Same-game results, post-game labels, and season aggregates are not pregame information.",
)
NOT_POSTGAME = _use(False, "This dataset is not a completed-game result table.")
NOT_HISTORICAL = _use(
    False,
    "No per-game availability time. A season row used inside that season leaks later games.",
)

FAMILY_USES = {
    "schedule": _uses(
        pregame=_use(
            True,
            "start_time is scheduled tip, not actual tip. status and status_text are not pregame features. Seasons 1997-2026 were fetched once in November 2026.",
            "prediction uses game_id, game_date, start_time, team ids, game_type, and neutral_site only",
        ),
        historical=_use(
            True,
            "Schedule identity for a game whose game_date is strictly before the predicted game_date.",
            "feature.game_date < predicted.game_date",
        ),
        postgame=_use(
            False,
            "status inside a later snapshot is not the status traders saw on the game date.",
        ),
    ),
    "identity": _uses(
        pregame=_use(
            True,
            "Identity columns only. games has no tip clock. players stores the latest name, not a name history.",
            "join on nba_game_id, nba_team_id, or nba_player_id; do not read outcome columns",
        ),
        historical=_use(
            True,
            "Identity for a prior game_date. Not a result.",
            "feature.game_date < predicted.game_date when a game_date exists",
        ),
        postgame=NOT_POSTGAME,
    ),
    "postgame_box": _uses(
        pregame=NOT_PREGAME,
        historical=_use(
            True,
            "Final box score. Usable only when feature.game_date is strictly before the predicted game_date. Same-day earlier tips are not treated as known.",
            "feature.game_date < predicted.game_date",
        ),
        postgame=_use(
            True,
            "Completed-game results and labels.",
            "the question is about a completed game",
        ),
    ),
    "game_clock": _uses(
        pregame=NOT_PREGAME,
        historical=_use(
            True,
            "Prior completed games only. time, in_time, and out_time stay elapsed game-clock seconds.",
            "feature game is complete and feature.game_date < predicted.game_date; do not add game clock to scheduled_start_utc",
        ),
        postgame=_use(
            True,
            "Play-by-play and stints describe a completed game. Running score includes the eventual result.",
            "post-game description only",
        ),
    ),
    "injury": _uses(
        pregame=_use(
            True,
            "Publication time. A report is usable only when report_time precedes the prediction and the scheduled tip. A player absent from a report is not healthy.",
            "report_time < prediction_timestamp AND report_time < schedule.start_time",
        ),
        historical=_use(
            True,
            "Earlier reports are publication history, not proof the player was healthy when unlisted.",
            "report_time < prediction_timestamp",
        ),
        postgame=_use(
            False,
            "The saved row is a pre-tip report, not the post-game DNP.",
        ),
    ),
    "espn_injury": _uses(
        pregame=_use(
            False,
            "fetched_at begins 2026-11-12, after the Polymarket price window. updated_at is ESPN's edit time and is not the catalog availability time.",
        ),
        historical=_use(
            True,
            "Availability is fetched_at, which can be later than updated_at.",
            "fetched_at < prediction_timestamp",
        ),
        postgame=NOT_POSTGAME,
    ),
    "roster_daily": _uses(
        pregame=_use(
            False,
            "as_of_date is the US Eastern fetch date starting 2026-11-05. No overlap with the price window. A missing day is a failed fetch, not a roster fact.",
        ),
        historical=_use(
            True,
            "Latest snapshot on or before a decision date only when that date is on or after 2026-11-05.",
            "as_of_date <= decision_date AND as_of_date >= DATE '2026-11-05'",
        ),
        postgame=NOT_POSTGAME,
    ),
    "season_aggregate": _uses(
        pregame=NOT_PREGAME,
        historical=NOT_HISTORICAL,
        postgame=_use(
            True,
            "A finished season's aggregate describes games already played. The current season is a running total.",
            "season is complete before the question's as-of date",
        ),
    ),
    "betting": _uses(
        pregame=_use(
            False,
            "No observation timestamp. Open and close are not placed before tip from this table. ESPN rows are fetched after the game is final.",
        ),
        historical=_use(
            False,
            "Closing numbers without an availability clock are not historical pregame features.",
        ),
        postgame=_use(
            False,
            "The line is not a final score. It is a retrospective sportsbook comparison.",
        ),
        sportsbook=_use(
            True,
            "Provider and open/close labels stay on the row. Comparison is retrospective because availability time is absent.",
            "label the comparison as retrospective; do not treat close_* as a verified pre-tip print",
        ),
    ),
    "daily_after_window": _uses(
        pregame=_use(
            False,
            "The stored as-of dates start after 2026-10-08. They do not cover the Polymarket price window.",
        ),
        historical=_use(
            True,
            "A daily row is knowable only after its as-of or through date, which is outside the current price tape.",
            "as_of_date <= decision_date OR through_date < decision_date",
        ),
        postgame=NOT_POSTGAME,
    ),
    "retrospective_rating": _uses(
        pregame=NOT_PREGAME,
        historical=NOT_HISTORICAL,
        postgame=_use(
            True,
            "The publication or built date restates finished seasons. It is not the rating knowable on a game date inside the season.",
            "use only as a description of a season already finished before the built or as-of date",
        ),
    ),
}

# source_dataset, source_key, family, temporal_eligibility, batch, primary key,
# season_partitioned, column_inventory, grain
_DATASETS: tuple[tuple[Any, ...], ...] = (
    ("players", "catalog", "identity", "identity_latest_name_only", 1, ("player_id",), False, "dictionary_named", "One row per player_id. Latest name only. Catalog table inside nba.duckdb, not a publisher season Parquet."),
    ("team_seasons", "stats", "identity", "identity_no_event_time", 1, ("season", "team_id"), True, "dictionary_named", "One row per team that played that season, including All-Star and international opponents."),
    ("player_seasons", "stats", "identity", "identity_no_event_time", 1, ("season", "player_id"), True, "dictionary_named", "One row per player who played, has season stats, or is on a roster."),
    ("games", "stats", "identity", "identity_no_tip_clock", 1, ("season", "game_id"), True, "dictionary_named", "One row per game present in team_game_logs. No tip timestamp."),
    ("schedule", "stats", "schedule", "scheduled_tip_not_actual", 1, ("season", "game_id"), True, "dictionary_named", "One row per scheduleleaguev2 game, played or not. start_time is scheduled tip."),
    ("team_game_logs", "stats", "postgame_box", "postgame_results_prior_game_lag_only", 2, ("season", "game_id", "team_id"), True, "dictionary_partial", "One row per team per game. Traditional and advanced box score."),
    ("player_game_logs", "stats", "postgame_box", "postgame_results_prior_game_lag_only", 2, ("season", "game_id", "player_id"), True, "dictionary_partial", "One row per player who played. DNPs are absent."),
    ("player_season_stats", "stats", "season_aggregate", "retrospective_season_aggregate", 2, ("season", "season_type", "player_id"), True, "dictionary_named", "One row per player per season_type. Season totals, not an as-of panel."),
    ("player_box", "espn", "postgame_box", "postgame_results_prior_game_lag_only", 2, ("season", "game_id", "player_id"), True, "dictionary_named", "One ESPN player-game row."),
    ("team_box", "espn", "postgame_box", "postgame_results_prior_game_lag_only", 2, ("season", "game_id", "team_id"), True, "dictionary_named", "One ESPN team-game row."),
    ("injury_report", "stats", "injury", "publication_time_before_prediction", 3, ("report_time", "game_id", "player_id"), True, "dictionary_named", "One row per saved report, game, and listed player."),
    ("espn_injuries", "espn", "espn_injury", "collection_time_not_interchangeable_with_update", 3, ("fetched_at", "player_id"), True, "dictionary_named", "One row per ESPN injury fetch and player."),
    ("rosters_daily", "stats", "roster_daily", "collection_date_after_price_window", 3, ("as_of_date", "team_id", "player_id"), True, "dictionary_named", "One row per roster fetch date, team, and player."),
    ("betting_lines", "espn", "betting", "retrospective_lines_no_availability_clock", 3, ("season", "game_id", "provider_id"), True, "dictionary_named", "One row per game and sportsbook provider. No odds timestamp."),
    ("game_events", "stats", "game_clock", "game_clock_not_utc", 4, ("game_id", "action_id"), True, "dictionary_named", "One row per play-by-play action. time is elapsed game-clock seconds."),
    ("game_rotations", "stats", "game_clock", "game_clock_not_utc", 4, ("game_id", "player_id", "in_time"), True, "dictionary_named", "One row per player stint. in_time and out_time are elapsed game-clock seconds."),
    ("player_game_status", "stats", "postgame_box", "postgame_label_not_pregame_status", 4, ("game_id", "player_id"), True, "dictionary_named", "Post-game availability label. Not a pregame injury designation."),
    ("four_factors", "espn", "postgame_box", "postgame_results_prior_game_lag_only", 4, ("season", "game_id", "team_id", "action_type"), True, "dictionary_named", "One row per team, game, and ESPN action type."),
    ("player_details", "espn", "postgame_box", "postgame_results_prior_game_lag_only", 5, ("season", "game_id", "player_id", "action_type"), True, "dictionary_named", "One row per player, game, and finer ESPN action type."),
    ("net_pts_season", "espn", "season_aggregate", "retrospective_season_aggregate", 5, ("season", "season_type", "player_id"), True, "dictionary_named", "ESPN season totals. Not an as-of panel."),
    ("bbref_team_stats", "bbref", "season_aggregate", "retrospective_season_aggregate", 5, ("season", "team_id"), True, "dictionary_named", "One Basketball-Reference team regular-season row."),
    ("bbref_salaries", "bbref", "season_aggregate", "no_publication_timestamp", 5, ("season", "team_id", "bbref_id"), True, "dictionary_named", "One salary row per player, team, and season. No publication date."),
    ("ctg_team_summary", "ctg", "retrospective_rating", "retrospective_single_scrape_date", 5, ("season", "season_type", "team_id"), True, "dictionary_named", "Cleaning the Glass team-season summary. as_of_date is the scrape, not a daily panel."),
    ("epm", "dunksandthrees", "retrospective_rating", "retrospective_season_snapshot", 5, ("season", "season_type", "player_id"), True, "dictionary_named", "Actual EPM for a season. No as-of column."),
    ("epm_predictive", "dunksandthrees", "retrospective_rating", "retrospective_snapshot_dates_only", 5, ("season", "player_id"), True, "dictionary_named", "One prediction per player on the saved file."),
    ("epm_daily", "dunksandthrees", "daily_after_window", "fetch_date_after_price_window", 5, ("as_of_date", "season_type", "player_id"), True, "dictionary_named", "Actual EPM on a fetch date. Starts after the price window."),
    ("epm_predictive_daily", "dunksandthrees", "daily_after_window", "fetch_date_after_price_window", 5, ("as_of_date", "player_id"), True, "dictionary_named", "Predictive EPM on a fetch date. Starts after the price window."),
    ("team_epm", "dunksandthrees", "daily_after_window", "fetch_date_after_price_window", 5, ("season", "team_id"), True, "dictionary_named", "Latest Dunks and Threes team rating day."),
    ("team_epm_daily", "dunksandthrees", "daily_after_window", "fetch_date_after_price_window", 5, ("as_of_date", "team_id"), True, "dictionary_named", "Team rating on a fetch date. Starts after the price window."),
    ("openrapm", "openrapm", "retrospective_rating", "retrospective_refit_single_built_date", 5, ("season", "player_id"), True, "dictionary_named", "Player-season OpenRAPM rating. built is a model-version date for the whole history."),
    ("team_openrapm", "openrapm", "daily_after_window", "no_price_window_overlap", 5, ("season", "team_id"), True, "dictionary_named", "Latest OpenRAPM team power rating."),
    ("team_openrapm_daily", "openrapm", "daily_after_window", "no_price_window_overlap", 5, ("through_date", "team_id"), True, "dictionary_named", "OpenRAPM team power by through_date. Starts after the price window."),
)


def dataset_name(source_dataset: str) -> str:
    return f"nba_{source_dataset}"


def catalog_datasets() -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for item in _DATASETS:
        source_dataset, source_key, family, temporal, batch, primary_key, partitioned, inventory, grain = item
        rows.append({
            "dataset_name": dataset_name(source_dataset),
            "source_dataset": source_dataset,
            "source_key": source_key,
            "layer": "catalog_table" if source_dataset == "players" else "raw_source_parquet",
            "family": family,
            "temporal_eligibility": temporal,
            "batch": batch,
            "primary_key": list(primary_key),
            "season_partitioned": partitioned,
            "column_inventory": inventory,
            "grain": grain,
            "description": grain,
            "uses": FAMILY_USES[family],
            "license_status": LICENSE_STATUS,
            "license_classification": LICENSE_STATUS,
            "research_approval": "blocked",
        })
    for derived in DERIVED_VIEWS:
        rows.append({
            "dataset_name": dataset_name(derived),
            "source_dataset": derived,
            "source_key": "stats",
            "layer": "derived_view",
            "family": "season_aggregate",
            "temporal_eligibility": "derived_view_not_a_source_file",
            "batch": None,
            "primary_key": ["season", "season_type", "player_id"],
            "season_partitioned": True,
            "column_inventory": "dictionary_named",
            "grain": "Publisher SQL projection of player_season_stats. Not a second physical file.",
            "description": "Derived view. Counting stats are rescaled by the publisher SQL. Rates, gp, and poss are not scaled. A zero denominator stays null.",
            "storage_dataset": "nba_player_season_stats",
            "uses": FAMILY_USES["season_aggregate"],
            "license_status": LICENSE_STATUS,
            "license_classification": LICENSE_STATUS,
            "research_approval": "blocked",
        })
    return rows


def physical_datasets() -> list[dict[str, Any]]:
    return [row for row in catalog_datasets() if row["layer"] != "derived_view"]


def by_source_dataset() -> dict[str, dict[str, Any]]:
    return {row["source_dataset"]: row for row in catalog_datasets()}


def canonical_pin_bytes(
    github_commit: str,
    metadata_sha256: str,
    duckdb_sha256: str,
    files: list[dict[str, Any]],
) -> bytes:
    """Bytes whose SHA-256 is the source revision.

    The document is the GitHub commit, the metadata snapshot hash, and the
    sorted publisher file checksums. It does not include the revision id.
    """

    body = {
        "duckdb_sha256": duckdb_sha256,
        "duckdb_url": DUCKDB_URL,
        "files": sorted(
            (
                {
                    "byte_size": int(item["byte_size"]),
                    "etag": item.get("etag"),
                    "sha256": item["sha256"],
                    "url": item["url"],
                }
                for item in files
            ),
            key=lambda item: item["url"],
        ),
        "github_commit": github_commit,
        "github_repository": GITHUB_REPO,
        "metadata_json_sha256": metadata_sha256,
        "metadata_url": METADATA_URL,
        "pin_version": 1,
    }
    return json.dumps(body, sort_keys=True, separators=(",", ":")).encode("utf-8")


def source_revision_id(pin_bytes: bytes) -> str:
    return hashlib.sha256(pin_bytes).hexdigest()


def curated_revision_id(source_revision: str) -> str:
    payload = f"{CURATED_TRANSFORM}\n{source_revision}".encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def decide_upload(existing: dict[str, Any] | None, byte_size: int, md5_b64: str) -> str:
    """Return upload, reuse, or refuse. Never overwrite a different object."""

    if existing is None:
        return "upload"
    existing_size = existing.get("size")
    existing_md5 = existing.get("md5_hash")
    if existing_size is None or existing_md5 is None:
        return "refuse"
    if int(existing_size) == int(byte_size) and existing_md5 == md5_b64:
        return "reuse"
    return "refuse"
