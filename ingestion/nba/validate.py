"""Fourteen validation gates.

Licensing can pass while data quality fails and while pregame use stays
disallowed. Rows are never deleted or repaired to make a gate pass.
"""

from __future__ import annotations

from typing import Any

import duckdb

from ingestion.nba.spec import (
    ALL_GATES,
    GAME_ID_PREFIX,
    CROSSWALK_RECONCILIATION,
    HIGH_CONFIDENCE_EXPECTED,
    LICENSE_DECISION_NOTE,
    LICENSE_DECISION_ON,
    LICENSE_STATUS,
    QUALITY_GATES,
    SCHEDULE_NOT_IN_GAMES,
    STATUS_VOCAB,
    by_source_dataset,
    temporal_class,
)

KNOWN_GAPS: dict[str, list[dict[str, str]]] = {
    "schedule": [
        {"exception_key": "schedule_not_in_games", "description": "0011300114 and 0011600107 are on the schedule and not in games. 0011600008 is omitted."},
        {"exception_key": "schedule_snapshot", "description": "Seasons 1997-2026 were fetched once in November 2026. Postponements are the final schedule, not the listing traders saw."},
    ],
    "games": [
        {"exception_key": "neutral_site_null_teams", "description": "home_team_id and away_team_id stay null at neutral sites."},
    ],
    "injury_report": [
        {"exception_key": "three_unidentified_window_games", "description": "The overlap audit found 3,580 injury-report games against 3,583 non-preseason non-all-star window games. The three ids were not identified. Rows were not invented."},
        {"exception_key": "absent_is_not_healthy", "description": "A player or a NOT YET SUBMITTED team absent from a report is not recorded as healthy."},
        {
            "exception_key": "schedule_games_absent_from_games",
            "description": (
                "Game ids 0022600341 through 0022600354 are on the schedule for 2026-12-12 and 2026-12-13 "
                "and are not in games. games contains played games only. injury_report.game_id is validated "
                "against schedule. These rows are kept. Other datasets still require played-game ids to exist in games."
            ),
        },
    ],
    "player_box": [
        {"exception_key": "unidentified_missing_games", "description": "The overlap audit found two 2026 regular-season games and one 2027 regular-season game in games and absent from player_box. Ids were not identified."},
    ],
    "betting_lines": [
        {"exception_key": "no_availability_timestamp", "description": "Open and close numbers have no observation timestamp. They are retrospective sportsbook comparisons."},
    ],
    "game_events": [
        {"exception_key": "game_clock_not_utc", "description": "time is elapsed game-clock seconds. It is not added to scheduled tip."},
        {"exception_key": "person_id_not_player_id", "description": "person_id can be a player, a coach, or an unexplained id. It is not copied into player_id."},
    ],
    "game_rotations": [
        {"exception_key": "game_clock_not_utc", "description": "in_time and out_time are elapsed game-clock seconds, not UTC."},
    ],
    "player_game_status": [
        {"exception_key": "postgame_label", "description": "starter, played, and status are post-game facts, not a published pregame injury designation."},
    ],
    "player_game_logs": [
        {"exception_key": "nba_advanced_scale_unresolved", "description": "NBA advanced percentage columns stay unscaled. The fraction-versus-percent question is unresolved."},
    ],
    "team_game_logs": [
        {"exception_key": "nba_advanced_scale_unresolved", "description": "NBA advanced percentage columns stay unscaled."},
    ],
    "openrapm": [
        {"exception_key": "single_built_date", "description": "built is one retrospective model date for every historical season."},
    ],
    "ctg_team_summary": [
        {"exception_key": "single_scrape_date", "description": "as_of_date is the scrape date of a season summary, not a daily panel."},
    ],
}


def _check(name: str, result: str, observed: Any = None, expected: Any = None, exception_key: str | None = None) -> dict[str, Any]:
    return {
        "check_name": name,
        "result": result,
        "observed": observed,
        "expected": expected,
        "exception_key": exception_key,
    }


def _string_type(type_name: str) -> bool:
    lowered = type_name.lower()
    return "string" in lowered or "utf8" in lowered or "large_string" in lowered


def _time_type(type_name: str) -> bool:
    lowered = type_name.lower()
    return "date" in lowered or "timestamp" in lowered or lowered.startswith("time")


def _quote_paths(paths: list[str]) -> str:
    return "[" + ", ".join("'" + path.replace("'", "''") + "'" for path in paths) + "]"


def _open() -> duckdb.DuckDBPyConnection:
    connection = duckdb.connect(database=":memory:")
    connection.execute("SET TimeZone = 'UTC'")
    return connection


def _schema_by_season(files: list[dict[str, Any]]) -> dict[str, list[str]]:
    found: dict[str, list[str]] = {}
    for item in files:
        key = str(item.get("season_end_year"))
        found[key] = [column["name"] for column in item.get("schema") or []]
    return found


def validate_dataset(
    source_dataset: str,
    files: list[dict[str, Any]],
    curated_files: list[dict[str, Any]],
    gcs_files: list[dict[str, Any]],
    reference: dict[str, list[str]] | None,
    crosswalk_summary: dict[str, Any] | None,
    metadata_row: dict[str, Any] | None,
) -> dict[str, Any]:
    spec = by_source_dataset()[source_dataset]
    checks: list[dict[str, Any]] = []
    connection = _open()
    raw_paths = [item["local_path"] for item in files]
    curated_paths = [item["local_path"] for item in curated_files]
    raw_sql = f"read_parquet({_quote_paths(raw_paths)}, union_by_name = true)"
    try:
        footer_rows = sum(int(item["row_count"]) for item in files)
        counted = connection.execute(f"SELECT count(*) FROM {raw_sql}").fetchone()[0]
        checks.append(_check(
            "row_count",
            "pass" if footer_rows == counted else "fail",
            {"footer_rows": footer_rows, "count_rows": counted},
            {"footer_equals_count": True},
        ))

        checksum_bad = [
            item["object_name"]
            for item in gcs_files
            if item.get("md5_hash") != item.get("expected_md5") or int(item.get("byte_size", -1)) != int(item.get("expected_size", -2))
        ]
        checks.append(_check(
            "source_checksum",
            "pass" if gcs_files and not checksum_bad and len(gcs_files) == len(files) else "fail",
            {"files": len(gcs_files), "mismatches": checksum_bad},
            {"each_object_md5_and_size_match": True},
        ))

        identifier_problems = []
        missing_pk = []
        for item in files:
            names = {column["name"]: column["type"] for column in item.get("schema") or []}
            for column in spec["primary_key"]:
                if column not in names:
                    missing_pk.append({"file": item.get("season_end_year"), "column": column})
            for column, type_name in names.items():
                if column in {"game_id", "team_id", "player_id", "person_id", "provider_id", "home_team_id", "away_team_id", "opp_team_id", "bbref_id", "num"} and not _string_type(type_name):
                    identifier_problems.append({"column": column, "type": type_name, "season": item.get("season_end_year")})
        schema_ok = not identifier_problems and not missing_pk
        checks.append(_check(
            "schema_type",
            "pass" if schema_ok else "fail",
            {
                "identifier_problems": identifier_problems[:20],
                "missing_primary_key": missing_pk[:20],
                "schema_by_season": _schema_by_season(files),
            },
            {"identifier_columns_are_strings": True, "primary_key_columns_present": True},
        ))

        pk_cols = ", ".join(spec["primary_key"])
        duplicate_groups = connection.execute(
            f"""
            SELECT count(*) FROM (
                SELECT {pk_cols}, count(*) AS n
                FROM {raw_sql}
                GROUP BY {pk_cols}
                HAVING count(*) > 1
            )
            """
        ).fetchone()[0]
        checks.append(_check(
            "primary_key_uniqueness",
            "pass" if duplicate_groups == 0 else "fail",
            {"duplicate_key_groups": duplicate_groups},
            {"duplicate_key_groups": 0},
        ))

        checks.append(_referential(connection, source_dataset, raw_sql, reference))
        checks.append(_coverage(connection, source_dataset, raw_sql, files, metadata_row))
        checks.append(_nulls(connection, source_dataset, raw_sql, spec))
        checks.append(_ranges(connection, source_dataset, raw_sql))
        checks.append(_fanout(connection, source_dataset, raw_sql, reference))
        checks.append(_curated(connection, source_dataset, files, curated_files))
        gaps = KNOWN_GAPS.get(source_dataset, [])
        checks.append(_check(
            "known_gaps_documented",
            "pass_with_exception" if gaps else "pass",
            {"exceptions": [gap["exception_key"] for gap in gaps]},
            {"documented": True},
            gaps[0]["exception_key"] if gaps else None,
        ))
        checks.append(_check(
            "licensing",
            "pass" if spec["license_status"] == LICENSE_STATUS else "fail",
            {
                "license_status": LICENSE_STATUS,
                "license_decision_on": LICENSE_DECISION_ON,
                "note": LICENSE_DECISION_NOTE,
                "does_not_set": ["data_quality_status", "temporal_eligibility", "research_approval"],
            },
            {"license_status": "approved"},
        ))
        checks.append(_temporal(spec, files))
        checks.append(_crosswalk(crosswalk_summary, source_dataset))
    finally:
        connection.close()

    by_name = {item["check_name"]: item for item in checks}
    missing = [name for name in ALL_GATES if name not in by_name]
    if missing:
        raise RuntimeError(f"Missing gates for {source_dataset}: {missing}")
    quality_pass = all(by_name[name]["result"] in {"pass", "pass_with_exception"} for name in QUALITY_GATES)
    overall_pass = all(by_name[name]["result"] in {"pass", "pass_with_exception"} for name in ALL_GATES)
    return {
        "source_dataset": source_dataset,
        "dataset_name": spec["dataset_name"],
        "checks": checks,
        "data_quality_status": "pass" if quality_pass else "fail",
        "overall_result": "pass" if overall_pass else "fail",
        "license_status": spec["license_status"],
        "temporal_eligibility": spec["temporal_eligibility"],
        "research_approval": "blocked",
        "known_gaps": gaps,
        "row_count": sum(int(item["row_count"]) for item in files),
        "byte_size": sum(int(item["byte_size"]) for item in files),
    }


def _player_orphans(connection: duckdb.DuckDBPyConnection, raw_sql: str, columns: set[str], reference: dict[str, list[str]], dataset: str) -> int:
    if "player_id" not in columns or not reference.get("players") or dataset == "bbref_salaries":
        return 0
    players_sql = _quote_paths(reference["players"])
    return connection.execute(
        f"""
        SELECT count(*) FROM {raw_sql} AS fact
        ANTI JOIN (SELECT player_id FROM read_parquet({players_sql})) AS players
          ON fact.player_id = players.player_id
        WHERE fact.player_id IS NOT NULL
        """
    ).fetchone()[0]


def _injury_report_referential(
    connection: duckdb.DuckDBPyConnection,
    raw_sql: str,
    columns: set[str],
    reference: dict[str, list[str]],
) -> dict[str, Any]:
    """injury_report.game_id references schedule, including games that have not been played.

    Absence from games is not a foreign-key failure. A game id in neither schedule
    nor a season, date, or team mismatch is a real failure. Other datasets are unchanged.
    """

    schedule_paths = reference.get("schedule") or []
    if not schedule_paths:
        return _check(
            "identifier_referential",
            "fail",
            {"schedule_reference": False},
            {"game_id_in_schedule": True},
        )
    schedule_sql = _quote_paths(schedule_paths)
    missing = connection.execute(
        f"""
        SELECT DISTINCT fact.game_id
        FROM {raw_sql} AS fact
        ANTI JOIN (SELECT DISTINCT game_id FROM read_parquet({schedule_sql})) AS schedule
          ON fact.game_id = schedule.game_id
        WHERE fact.game_id IS NOT NULL
        """
    ).fetchall()
    missing_ids = sorted(str(row[0]) for row in missing)
    season_mismatch = 0
    date_mismatch = 0
    team_mismatch = 0
    if "season" in columns:
        season_mismatch = connection.execute(
            f"""
            SELECT count(*) FROM {raw_sql} AS fact
            JOIN read_parquet({schedule_sql}) AS schedule ON fact.game_id = schedule.game_id
            WHERE fact.season IS DISTINCT FROM schedule.season
            """
        ).fetchone()[0]
    if "game_date" in columns:
        date_mismatch = connection.execute(
            f"""
            SELECT count(*) FROM {raw_sql} AS fact
            JOIN read_parquet({schedule_sql}) AS schedule ON fact.game_id = schedule.game_id
            WHERE fact.game_date IS DISTINCT FROM schedule.game_date
            """
        ).fetchone()[0]
    if "team_id" in columns:
        team_mismatch = connection.execute(
            f"""
            SELECT count(*) FROM {raw_sql} AS fact
            JOIN read_parquet({schedule_sql}) AS schedule ON fact.game_id = schedule.game_id
            WHERE fact.team_id IS NOT NULL
              AND schedule.home_team_id IS NOT NULL
              AND schedule.away_team_id IS NOT NULL
              AND fact.team_id NOT IN (schedule.home_team_id, schedule.away_team_id)
            """
        ).fetchone()[0]
    temporal = {"rows_before_scheduled_tip": None, "rows_at_or_after_scheduled_tip": None}
    if "report_time" in columns:
        before_tip, after_tip = connection.execute(
            f"""
            SELECT
                count(*) FILTER (WHERE fact.report_time < schedule.start_time),
                count(*) FILTER (WHERE fact.report_time >= schedule.start_time)
            FROM {raw_sql} AS fact
            JOIN read_parquet({schedule_sql}) AS schedule ON fact.game_id = schedule.game_id
            WHERE schedule.start_time IS NOT NULL
            """
        ).fetchone()
        temporal = {
            "rows_before_scheduled_tip": before_tip,
            "rows_at_or_after_scheduled_tip": after_tip,
            "start_time_is_scheduled_tip": True,
            "actual_start_time_utc": None,
        }
    player_orphans = _player_orphans(connection, raw_sql, columns, reference, "injury_report")
    not_in_games = None
    if reference.get("games"):
        games_sql = _quote_paths(reference["games"])
        not_in_games = connection.execute(
            f"""
            SELECT count(DISTINCT fact.game_id)
            FROM {raw_sql} AS fact
            ANTI JOIN (SELECT DISTINCT game_id FROM read_parquet({games_sql})) AS games
              ON fact.game_id = games.game_id
            WHERE fact.game_id IS NOT NULL
            """
        ).fetchone()[0]
    observed = {
        "foreign_key": "schedule.game_id",
        "missing_from_schedule": missing_ids[:50],
        "missing_from_schedule_count": len(missing_ids),
        "season_mismatch_rows": season_mismatch,
        "game_date_mismatch_rows": date_mismatch,
        "team_mismatch_rows": team_mismatch,
        "player_id_orphans": player_orphans,
        "distinct_game_ids_absent_from_games": not_in_games,
        "absent_from_games_is_not_a_foreign_key_failure": True,
        **temporal,
    }
    if missing_ids or season_mismatch or date_mismatch or team_mismatch or player_orphans:
        return _check("identifier_referential", "fail", observed, {"schedule_foreign_key_failures": 0})
    if temporal.get("rows_at_or_after_scheduled_tip"):
        return _check(
            "identifier_referential",
            "pass_with_exception",
            observed,
            {"rows_at_or_after_scheduled_tip": 0},
            "report_time_not_before_scheduled_tip",
        )
    return _check("identifier_referential", "pass", observed, {"schedule_foreign_key_failures": 0})


def _referential(connection: duckdb.DuckDBPyConnection, dataset: str, raw_sql: str, reference: dict[str, list[str]] | None) -> dict[str, Any]:
    if not reference or "games" not in reference or dataset == "games":
        return _check("identifier_referential", "pass", {"skipped_reason": "reference not required or this is the games spine"}, {"orphans_outside_allowlist": 0})
    columns = {row[0] for row in connection.execute(f"DESCRIBE SELECT * FROM {raw_sql}").fetchall()}
    if "game_id" not in columns or dataset == "schedule":
        player_orphans = _player_orphans(connection, raw_sql, columns, reference, dataset)
        return _check(
            "identifier_referential",
            "fail" if player_orphans else "pass",
            {"game_id_present": "game_id" in columns, "player_id_orphans": player_orphans},
            {"player_id_orphans": 0},
        )
    if dataset == "injury_report":
        return _injury_report_referential(connection, raw_sql, columns, reference)
    games_sql = _quote_paths(reference["games"])
    orphans = connection.execute(
        f"""
        SELECT game_id FROM {raw_sql} AS fact
        ANTI JOIN (SELECT DISTINCT game_id FROM read_parquet({games_sql})) AS games
          ON fact.game_id = games.game_id
        WHERE fact.game_id IS NOT NULL
        """
    ).fetchall()
    orphan_ids = sorted({str(row[0]) for row in orphans})
    unexpected = [game_id for game_id in orphan_ids if game_id not in SCHEDULE_NOT_IN_GAMES]
    player_orphans = _player_orphans(connection, raw_sql, columns, reference, dataset)
    if unexpected or player_orphans:
        result = "fail"
    elif orphan_ids:
        result = "pass_with_exception"
    else:
        result = "pass"
    return _check(
        "identifier_referential",
        result,
        {
            "orphan_game_ids": orphan_ids[:50],
            "orphan_game_count": len(orphan_ids),
            "player_id_orphans": player_orphans,
        },
        {"unexpected_orphans": 0, "allowlist": sorted(SCHEDULE_NOT_IN_GAMES)},
        "schedule_not_in_games" if result == "pass_with_exception" else None,
    )


def _coverage(connection: duckdb.DuckDBPyConnection, dataset: str, raw_sql: str, files: list[dict[str, Any]], metadata_row: dict[str, Any] | None) -> dict[str, Any]:
    seasons = sorted(int(item["season_end_year"]) for item in files if item.get("season_end_year") is not None)
    missing = []
    if seasons:
        missing = [year for year in range(seasons[0], seasons[-1] + 1) if year not in set(seasons)]
    date_range = None
    columns = {row[0] for row in connection.execute(f"DESCRIBE SELECT * FROM {raw_sql}").fetchall()}
    if "game_date" in columns:
        date_range = connection.execute(f"SELECT min(game_date), max(game_date) FROM {raw_sql}").fetchone()
    metadata_ok = True
    if metadata_row and seasons:
        metadata_ok = int(metadata_row["first_season"]) == seasons[0] and int(metadata_row["last_season"]) == seasons[-1]
        metadata_ok = metadata_ok and int(metadata_row["seasons"]) == len(seasons)
    result = "pass" if not missing and metadata_ok else "fail"
    return _check(
        "season_date_coverage",
        result,
        {
            "seasons": seasons,
            "missing_season_numbers": missing,
            "game_date_min": None if not date_range else str(date_range[0]),
            "game_date_max": None if not date_range else str(date_range[1]),
            "metadata": metadata_row,
        },
        {"missing_season_numbers": [], "metadata_span_matches": True},
    )


def _nulls(connection: duckdb.DuckDBPyConnection, dataset: str, raw_sql: str, spec: dict[str, Any]) -> dict[str, Any]:
    columns = [row[0] for row in connection.execute(f"DESCRIBE SELECT * FROM {raw_sql}").fetchall()]
    interesting = [column for column in columns if column in set(spec["primary_key"]) | {"game_id", "player_id", "team_id", "start_time", "time", "in_time", "out_time", "report_time", "fetched_at", "updated_at", "game_date"}]
    rates = {}
    total = connection.execute(f"SELECT count(*) FROM {raw_sql}").fetchone()[0]
    for column in interesting:
        nulls = connection.execute(f'SELECT count(*) FROM {raw_sql} WHERE "{column}" IS NULL').fetchone()[0]
        rates[column] = {"nulls": nulls, "rows": total}
    failed = False
    if "game_id" in rates and rates["game_id"]["nulls"]:
        failed = True
    if "player_id" in spec["primary_key"] and rates.get("player_id", {}).get("nulls"):
        failed = True
    if dataset == "games":
        bad = connection.execute(
            f"""
            SELECT count(*) FROM {raw_sql}
            WHERE neutral_site IS NOT TRUE
              AND (home_team_id IS NULL OR away_team_id IS NULL)
            """
        ).fetchone()[0]
        rates["non_neutral_null_teams"] = bad
        if bad:
            failed = True
    return _check("null_missing", "fail" if failed else "pass", rates, {"required_ids_null_only_where_documented": True})


def _ranges(connection: duckdb.DuckDBPyConnection, dataset: str, raw_sql: str) -> dict[str, Any]:
    columns = {row[0] for row in connection.execute(f"DESCRIBE SELECT * FROM {raw_sql}").fetchall()}
    observed: dict[str, Any] = {}
    failed = False
    if "game_id" in columns:
        bad = connection.execute(
            f"SELECT count(*) FROM {raw_sql} WHERE game_id IS NOT NULL AND NOT regexp_full_match(game_id, '^[0-9]{{10}}$')"
        ).fetchone()[0]
        observed["game_id_shape_failures"] = bad
        failed = failed or bad > 0
    if dataset == "games" and "game_type" in columns:
        clauses = " OR ".join(
            f"(substr(game_id, 1, 3) = '{prefix}' AND game_type <> '{game_type}')"
            for prefix, game_type in GAME_ID_PREFIX.items()
        )
        bad = connection.execute(f"SELECT count(*) FROM {raw_sql} WHERE {clauses}").fetchone()[0]
        observed["game_type_prefix_failures"] = bad
        failed = failed or bad > 0
    if "period" in columns:
        bad = connection.execute(f"SELECT count(*) FROM {raw_sql} WHERE period IS NOT NULL AND period < 1").fetchone()[0]
        observed["period_failures"] = bad
        failed = failed or bad > 0
    for column in ("time", "in_time", "out_time"):
        if column in columns:
            bad = connection.execute(
                f'SELECT count(*) FROM {raw_sql} WHERE "{column}" IS NOT NULL AND ("{column}" < 0 OR "{column}" > 2880 + 300 * 20)'
            ).fetchone()[0]
            observed[f"{column}_range_failures"] = bad
            failed = failed or bad > 0
    if dataset in STATUS_VOCAB and "status" in columns:
        values = [row[0] for row in connection.execute(f"SELECT DISTINCT status FROM {raw_sql} WHERE status IS NOT NULL").fetchall()]
        extra = sorted(set(values) - STATUS_VOCAB[dataset])
        observed["status_values"] = values
        observed["status_outside_vocabulary"] = extra
        failed = failed or bool(extra)
    return _check("value_range_unit", "fail" if failed else "pass", observed, {"failures": 0})


def _fanout(connection: duckdb.DuckDBPyConnection, dataset: str, raw_sql: str, reference: dict[str, list[str]] | None) -> dict[str, Any]:
    if not reference or "games" not in reference or dataset in {"games", "schedule", "players"}:
        return _check("duplicate_fanout", "pass", {"join": "not applicable"}, {"row_increase": 0})
    columns = {row[0] for row in connection.execute(f"DESCRIBE SELECT * FROM {raw_sql}").fetchall()}
    if "game_id" not in columns:
        return _check("duplicate_fanout", "pass", {"game_id": False}, {"row_increase": 0})
    games_sql = _quote_paths(reference["games"])
    fact_rows = connection.execute(f"SELECT count(*) FROM {raw_sql}").fetchone()[0]
    joined = connection.execute(
        f"""
        SELECT count(*) FROM {raw_sql} AS fact
        INNER JOIN (SELECT game_id FROM read_parquet({games_sql}) GROUP BY game_id) AS games
          ON fact.game_id = games.game_id
        """
    ).fetchone()[0]
    observed: dict[str, Any] = {"fact_rows": fact_rows, "joined_rows": joined}
    if "person_id" in columns and reference.get("players"):
        players_sql = _quote_paths(reference["players"])
        unmatched = connection.execute(
            f"""
            SELECT count(*) FROM {raw_sql} AS fact
            ANTI JOIN (SELECT player_id FROM read_parquet({players_sql})) AS players
              ON fact.person_id = players.player_id
            WHERE fact.person_id IS NOT NULL
            """
        ).fetchone()[0]
        observed["person_id_not_in_players"] = unmatched
        observed["person_id_note"] = "Reported fan-out risk. person_id is not inner-joined to players."
    return _check(
        "duplicate_fanout",
        "pass" if joined <= fact_rows else "fail",
        observed,
        {"joined_rows_do_not_exceed_fact_rows": True},
    )


def _curated(connection: duckdb.DuckDBPyConnection, dataset: str, files: list[dict[str, Any]], curated_files: list[dict[str, Any]]) -> dict[str, Any]:
    if len(files) != len(curated_files):
        return _check("source_curated_reconciliation", "fail", {"raw_files": len(files), "curated_files": len(curated_files)}, {"file_count_equal": True})
    problems = []
    curated_by_season = {item.get("season_end_year"): item for item in curated_files}
    for raw in files:
        curated = curated_by_season.get(raw.get("season_end_year"))
        if curated is None:
            problems.append({"season": raw.get("season_end_year"), "problem": "missing curated"})
            continue
        raw_path = raw["local_path"].replace("'", "''")
        curated_path = curated["local_path"].replace("'", "''")
        raw_rows = connection.execute(f"SELECT count(*) FROM read_parquet('{raw_path}')").fetchone()[0]
        curated_rows = connection.execute(f"SELECT count(*) FROM read_parquet('{curated_path}')").fetchone()[0]
        if raw_rows != curated_rows:
            problems.append({"season": raw.get("season_end_year"), "problem": "row_count", "raw": raw_rows, "curated": curated_rows})
            continue
        raw_columns = [row[0] for row in connection.execute(f"DESCRIBE SELECT * FROM read_parquet('{raw_path}')").fetchall()]
        select_list = ", ".join(f'"{column}"' for column in raw_columns)
        raw_hash = connection.execute(f"SELECT bit_xor(hash({select_list})) FROM read_parquet('{raw_path}')").fetchone()[0]
        curated_hash = connection.execute(f"SELECT bit_xor(hash({select_list})) FROM read_parquet('{curated_path}')").fetchone()[0]
        if raw_hash != curated_hash:
            problems.append({"season": raw.get("season_end_year"), "problem": "source_values_changed"})
        if dataset == "game_events":
            clock_type = connection.execute(f"SELECT typeof(game_clock_elapsed_seconds) FROM read_parquet('{curated_path}') LIMIT 1").fetchone()
            mismatch = connection.execute(
                f"SELECT count(*) FROM read_parquet('{curated_path}') WHERE game_clock_elapsed_seconds IS DISTINCT FROM time"
            ).fetchone()[0]
            if mismatch or not clock_type or "TIMESTAMP" in str(clock_type[0]).upper():
                problems.append({"season": raw.get("season_end_year"), "problem": "game_clock", "type": None if not clock_type else clock_type[0], "mismatches": mismatch})
    return _check(
        "source_curated_reconciliation",
        "pass" if not problems else "fail",
        {"problems": problems[:20]},
        {"row_counts_and_source_hashes_match": True},
    )


def _temporal(spec: dict[str, Any], files: list[dict[str, Any]]) -> dict[str, Any]:
    unclassified = []
    classified = []
    for item in files:
        for column in item.get("schema") or []:
            name = column["name"]
            if name in {"time", "in_time", "out_time", "as_of_date", "built", "through_date"} or _time_type(column["type"]):
                kind = temporal_class(spec["source_dataset"], name)
                if kind is None:
                    unclassified.append(name)
                else:
                    classified.append({"column": name, "class": kind})
    uses = spec["uses"]
    live_allowed = uses["live_prediction"]["allowed"]
    pregame_allowed = uses["pregame_prediction"]["allowed"]
    result = "pass" if not unclassified and not live_allowed else "fail"
    return _check(
        "temporal_semantics_registered",
        result,
        {
            "temporal_eligibility": spec["temporal_eligibility"],
            "pregame_prediction_allowed": pregame_allowed,
            "live_prediction_allowed": live_allowed,
            "classified_columns": classified[:40],
            "unclassified": sorted(set(unclassified)),
            "license_does_not_change_temporal_eligibility": True,
        },
        {"every_time_column_classified": True, "live_prediction": False},
    )


def crosswalk_is_reconciled(summary: dict[str, Any] | None) -> bool:
    """Pass only the completed reconciliation. Do not require 2,733 verified rows.

    Set A and set B are both 2,733 and are different sets. The verified
    one-to-one equal-start cohort is 2,727. Six events stay rejected_ambiguous.
    A result that raises the verified count to 2,733 does not pass.
    """

    if not summary:
        return False
    if summary.get("high_confidence") != HIGH_CONFIDENCE_EXPECTED:
        return False
    return all(summary.get(key) == expected for key, expected in CROSSWALK_RECONCILIATION.items())


def _crosswalk(summary: dict[str, Any] | None, dataset: str | None = None) -> dict[str, Any]:
    passed = crosswalk_is_reconciled(summary)
    observed: dict[str, Any] = dict(summary or {})
    observed["equal_scheduled_starts_are_not_actual_tip_times"] = True
    observed["verified_count_is_not_raised_to_2733"] = True
    if dataset and dataset != "schedule":
        observed["participation"] = (
            "This dataset is not the crosswalk. Games without a Polymarket market stay valid. "
            "The gate records the reconciled crosswalk, not a requirement that every row join to a market."
        )
    return _check(
        "crosswalk_reconciliation",
        "pass" if passed else "fail",
        observed,
        {
            "verified_one_to_one": HIGH_CONFIDENCE_EXPECTED,
            "set_a": CROSSWALK_RECONCILIATION["set_a_in_window_pair_slug"],
            "set_b": CROSSWALK_RECONCILIATION["set_b_exact_scheduled_start"],
            "sets_are_identical": False,
            "rejected_ambiguous": 6,
        },
    )
