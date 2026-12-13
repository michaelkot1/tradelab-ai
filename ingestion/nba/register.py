"""Register NBA metadata in local PostgreSQL. No fact rows are inserted."""

from __future__ import annotations

import json
from typing import Any

from psycopg2.extras import Json, execute_values

from ingestion.nba.spec import (
    CROSSWALK_AUDIT_ID,
    LICENSE_DECISION_NOTE,
    LICENSE_DECISION_ON,
    LICENSE_STATUS,
    catalog_datasets,
)


def _definition_rows(results: dict[str, dict[str, Any]]) -> list[tuple[Any, ...]]:
    rows = []
    for spec in catalog_datasets():
        result = results.get(spec["source_dataset"])
        quality = "pending" if result is None else result["data_quality_status"]
        seasons = []
        if result:
            coverage = next(item for item in result["checks"] if item["check_name"] == "season_date_coverage")
            seasons = coverage["observed"].get("seasons") or []
        rows.append((
            spec["dataset_name"],
            spec["source_dataset"],
            spec["source_key"],
            spec["layer"],
            spec["grain"],
            spec["description"],
            spec["primary_key"],
            spec["season_partitioned"],
            seasons[0] if seasons else None,
            seasons[-1] if seasons else None,
            spec["license_classification"],
            LICENSE_STATUS,
            LICENSE_DECISION_ON,
            LICENSE_DECISION_NOTE,
            quality,
            spec["temporal_eligibility"],
            spec.get("source_url"),
            spec["column_inventory"],
            spec["description"],
            spec["grain"],
        ))
    return rows


def register(connection, payload: dict[str, Any]) -> None:
    results = {item["source_dataset"]: item for item in payload["validations"]}
    with connection.cursor() as cursor:
        execute_values(
            cursor,
            """
            INSERT INTO raw.dataset_definitions (
                dataset_name, source_dataset, source_key, layer, grain, description,
                primary_key_columns, season_partitioned, season_end_year_min, season_end_year_max,
                license_classification, license_status, license_decision_on, license_decision_note,
                data_quality_status, temporal_eligibility, source_url, column_inventory,
                coverage_note, missing_data_note
            ) VALUES %s
            ON CONFLICT (dataset_name) DO UPDATE SET
                data_quality_status = EXCLUDED.data_quality_status,
                temporal_eligibility = EXCLUDED.temporal_eligibility,
                license_status = EXCLUDED.license_status,
                license_classification = EXCLUDED.license_classification,
                license_decision_note = EXCLUDED.license_decision_note,
                coverage_note = EXCLUDED.coverage_note,
                season_end_year_min = EXCLUDED.season_end_year_min,
                season_end_year_max = EXCLUDED.season_end_year_max
            """,
            _definition_rows(results),
        )
        cursor.execute("SELECT dataset_definition_id, dataset_name FROM raw.dataset_definitions")
        definition_ids = {name: definition_id for definition_id, name in cursor.fetchall()}
        _columns_and_rules(cursor, definition_ids, payload)
        _lake(cursor, payload, definition_ids)
        _validation(cursor, payload, definition_ids)
        _crosswalk(cursor, payload["crosswalk_rows"], bool(payload.get("crosswalk_passed")))
    connection.commit()


def _columns_and_rules(cursor, definition_ids: dict[str, int], payload: dict[str, Any]) -> None:
    from ingestion.nba.spec import by_source_dataset, temporal_class

    column_rows = []
    mapping_rows = []
    rule_rows = []
    for spec in catalog_datasets():
        definition_id = definition_ids[spec["dataset_name"]]
        schema = payload["schemas"].get(spec["source_dataset"], [])
        for column in schema:
            kind = temporal_class(spec["source_dataset"], column["name"])
            column_rows.append((
                definition_id,
                column["name"],
                column["type"],
                bool(column.get("nullable", True)),
                kind,
                None,
                "Source column preserved. Not rescaled and not retyped.",
                column["name"] in spec["primary_key"],
            ))
        for target, source, transform in _mappings(spec["source_dataset"]):
            mapping_rows.append((definition_id, source, target, transform, None))
        for use_name, rule in spec["uses"].items():
            rule_rows.append((
                definition_id,
                use_name,
                rule["allowed"],
                rule["predicate_sql"],
                rule["lag_rule"],
            ))
        if spec["layer"] == "derived_view":
            column_rows.append((
                definition_id,
                "season",
                "INTEGER",
                False,
                None,
                None,
                "Derived view reads player_season_stats. Not a separate file.",
                True,
            ))
    cursor.execute("DELETE FROM raw.dataset_column_mappings WHERE dataset_definition_id = ANY(%s)", (list(definition_ids.values()),))
    cursor.execute("DELETE FROM raw.dataset_columns WHERE dataset_definition_id = ANY(%s)", (list(definition_ids.values()),))
    cursor.execute("DELETE FROM raw.dataset_temporal_rules WHERE dataset_definition_id = ANY(%s)", (list(definition_ids.values()),))
    execute_values(
        cursor,
        """
        INSERT INTO raw.dataset_columns (
            dataset_definition_id, column_name, sql_type, nullable, temporal_class, unit, definition, is_primary_key
        ) VALUES %s
        """,
        column_rows,
    )
    execute_values(
        cursor,
        """
        INSERT INTO raw.dataset_column_mappings (
            dataset_definition_id, source_column, canonical_column, transform, notes
        ) VALUES %s
        """,
        mapping_rows,
    )
    execute_values(
        cursor,
        """
        INSERT INTO raw.dataset_temporal_rules (
            dataset_definition_id, use_name, allowed, predicate_sql, lag_rule
        ) VALUES %s
        """,
        rule_rows,
    )


def _mappings(source_dataset: str) -> list[tuple[str, str, str]]:
    rows = [("season_end_year", "season", "rename"), ("season_label", "season", "season_label")]
    if source_dataset == "schedule":
        rows.extend([
            ("scheduled_start_utc", "start_time", "rename"),
            ("designated_home_team_id", "home_team_id", "rename"),
        ])
    if source_dataset == "game_events":
        rows.append(("game_clock_elapsed_seconds", "time", "rename"))
    if source_dataset == "injury_report":
        rows.extend([
            ("published_at_utc", "report_time", "rename"),
            ("canonical_availability_status", "status", "rename"),
        ])
    if source_dataset == "espn_injuries":
        rows.extend([
            ("collected_at_utc", "fetched_at", "rename"),
            ("published_at_utc", "updated_at", "rename"),
        ])
    if source_dataset == "game_rotations":
        rows.extend([
            ("in_time", "in_time", "unmapped"),
            ("out_time", "out_time", "unmapped"),
        ])
    return rows


def _lake(cursor, payload: dict[str, Any], definition_ids: dict[str, int]) -> None:
    for dataset in payload["lake_datasets"]:
        cursor.execute(
            """
            INSERT INTO raw.lake_datasets (
                dataset_name, source_name, source_url, source_revision, license, snapshot_date,
                relative_path, format, compression, row_count, file_count, byte_size,
                min_timestamp_utc, max_timestamp_utc, schema_json, metadata, status, notes
            ) VALUES (
                %s, 'llimllib/nba_data', %s, %s, %s, DATE '2026-12-12',
                %s, 'parquet', 'zstd', %s, %s, %s,
                %s, %s, %s, %s, %s, %s
            )
            ON CONFLICT (dataset_name, source_revision) DO UPDATE SET
                row_count = EXCLUDED.row_count,
                file_count = EXCLUDED.file_count,
                byte_size = EXCLUDED.byte_size,
                status = EXCLUDED.status,
                schema_json = EXCLUDED.schema_json,
                metadata = EXCLUDED.metadata,
                notes = EXCLUDED.notes
            RETURNING dataset_id
            """,
            (
                dataset["dataset_name"],
                dataset["source_url"],
                payload["source_revision"],
                LICENSE_STATUS,
                dataset["relative_path"],
                dataset["row_count"],
                dataset["file_count"],
                dataset["byte_size"],
                dataset.get("min_timestamp_utc"),
                dataset.get("max_timestamp_utc"),
                Json(dataset["schema_json"]),
                Json(dataset["metadata"]),
                dataset["status"],
                dataset["notes"],
            ),
        )
        dataset_id = cursor.fetchone()[0]
        for file_row in dataset["files"]:
            cursor.execute(
                """
                INSERT INTO raw.lake_files (
                    dataset_id, relative_path, source_season, sha256, byte_size, row_count,
                    min_timestamp_utc, max_timestamp_utc
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (dataset_id, relative_path) DO UPDATE SET
                    sha256 = EXCLUDED.sha256,
                    byte_size = EXCLUDED.byte_size,
                    row_count = EXCLUDED.row_count,
                    source_season = EXCLUDED.source_season
                RETURNING file_id
                """,
                (
                    dataset_id,
                    file_row["relative_path"],
                    file_row.get("source_season"),
                    file_row["sha256"],
                    file_row["byte_size"],
                    file_row["row_count"],
                    file_row.get("min_timestamp_utc"),
                    file_row.get("max_timestamp_utc"),
                ),
            )
            file_id = cursor.fetchone()[0]
            cursor.execute(
                """
                INSERT INTO raw.nba_file_partitions (file_id, season_end_year, season_label, source_updated_at, crc32c)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (file_id) DO UPDATE SET
                    season_end_year = EXCLUDED.season_end_year,
                    season_label = EXCLUDED.season_label,
                    crc32c = EXCLUDED.crc32c
                """,
                (
                    file_id,
                    file_row.get("season_end_year"),
                    file_row.get("season_label"),
                    file_row.get("source_updated_at"),
                    file_row.get("crc32c"),
                ),
            )


def _validation(cursor, payload: dict[str, Any], definition_ids: dict[str, int]) -> None:
    for result in payload["validations"]:
        definition_id = definition_ids[result["dataset_name"]]
        for gap in result.get("known_gaps") or []:
            cursor.execute(
                """
                INSERT INTO raw.dataset_validation_exceptions (
                    dataset_definition_id, check_name, exception_key, description
                ) VALUES (%s, 'known_gaps_documented', %s, %s)
                ON CONFLICT (dataset_definition_id, check_name, exception_key) DO NOTHING
                """,
                (definition_id, gap["exception_key"], gap["description"]),
            )
        cursor.execute(
            """
            INSERT INTO raw.dataset_validation_runs (
                dataset_definition_id, source_revision, curated_revision, finished_at, overall_result, notes
            ) VALUES (%s, %s, %s, now(), %s, %s)
            ON CONFLICT (dataset_definition_id, source_revision, curated_revision) DO UPDATE SET
                overall_result = EXCLUDED.overall_result,
                finished_at = now(),
                notes = EXCLUDED.notes
            RETURNING validation_run_id
            """,
            (
                definition_id,
                payload["source_revision"],
                payload["curated_revision"],
                result["overall_result"],
                "License approval does not set data quality or temporal eligibility.",
            ),
        )
        run_id = cursor.fetchone()[0]
        cursor.execute("DELETE FROM raw.dataset_validation_checks WHERE validation_run_id = %s", (run_id,))
        check_rows = []
        for check in result["checks"]:
            exception_id = None
            if check.get("exception_key"):
                cursor.execute(
                    """
                    SELECT exception_id FROM raw.dataset_validation_exceptions
                    WHERE dataset_definition_id = %s AND check_name = 'known_gaps_documented' AND exception_key = %s
                    """,
                    (definition_id, check["exception_key"]),
                )
                found = cursor.fetchone()
                exception_id = None if found is None else found[0]
            check_rows.append((
                run_id,
                check["check_name"],
                check["result"],
                Json(check["observed"]),
                Json(check["expected"]),
                exception_id,
            ))
        execute_values(
            cursor,
            """
            INSERT INTO raw.dataset_validation_checks (
                validation_run_id, check_name, result, observed, expected, exception_id
            ) VALUES %s
            """,
            check_rows,
        )
        cursor.execute(
            """
            INSERT INTO raw.dataset_research_approvals (validation_run_id, decision, reason)
            SELECT %s, 'blocked', %s
            WHERE NOT EXISTS (
                SELECT 1 FROM raw.dataset_research_approvals WHERE validation_run_id = %s
            )
            """,
            (
                run_id,
                "License status approved on 2026-12-12 does not approve every modeling use. "
                f"temporal_eligibility={result['temporal_eligibility']}; "
                f"data_quality_status={result['data_quality_status']}.",
                run_id,
            ),
        )


def _crosswalk(cursor, rows: list[dict[str, Any]], crosswalk_passed: bool) -> None:
    cursor.execute("DELETE FROM raw.nba_game_crosswalk WHERE audit_id = %s", (CROSSWALK_AUDIT_ID,))
    if not rows:
        return
    cursor.execute(
        """
        CREATE TEMP TABLE nba_crosswalk_stage (
            polymarket_event_id text,
            polymarket_slug text,
            polymarket_season_label text,
            polymarket_game_start_time_text text,
            polymarket_game_start_time_utc timestamptz,
            nba_game_id text,
            nba_season_end_year integer,
            nba_game_date date,
            nba_scheduled_start_utc timestamptz,
            nba_home_team_id text,
            nba_away_team_id text,
            nba_game_type text,
            match_method text,
            match_status text,
            notes text
        ) ON COMMIT DROP
        """
    )
    execute_values(
        cursor,
        """
        INSERT INTO nba_crosswalk_stage (
            polymarket_event_id, polymarket_slug, polymarket_season_label,
            polymarket_game_start_time_text, polymarket_game_start_time_utc,
            nba_game_id, nba_season_end_year, nba_game_date, nba_scheduled_start_utc,
            nba_home_team_id, nba_away_team_id, nba_game_type, match_method, match_status, notes
        ) VALUES %s
        """,
        [
            (
                row.get("polymarket_event_id"),
                row.get("polymarket_slug"),
                row.get("polymarket_season_label"),
                row.get("polymarket_game_start_time_text"),
                row.get("polymarket_game_start_time_utc"),
                row.get("nba_game_id"),
                row.get("nba_season_end_year"),
                row.get("nba_game_date"),
                row.get("nba_scheduled_start_utc"),
                row.get("nba_home_team_id"),
                row.get("nba_away_team_id"),
                row.get("nba_game_type"),
                row.get("match_method"),
                row.get("match_status"),
                row.get("notes"),
            )
            for row in rows
        ],
    )
    cursor.execute(
        """
        INSERT INTO raw.nba_game_crosswalk (
            audit_id, polymarket_event_id, polymarket_slug, polymarket_season_label,
            polymarket_game_start_time_text, polymarket_game_start_time_utc,
            nba_game_id, nba_season_end_year, nba_game_date, nba_scheduled_start_utc,
            nba_home_team_id, nba_away_team_id, nba_game_type, match_method,
            start_time_delta_seconds, start_time_equal, price_window_start, price_window_end,
            inside_price_window, match_status, validation_result, notes
        )
        SELECT
            %s,
            polymarket_event_id, polymarket_slug, polymarket_season_label,
            polymarket_game_start_time_text, polymarket_game_start_time_utc,
            nba_game_id, nba_season_end_year, nba_game_date, nba_scheduled_start_utc,
            nba_home_team_id, nba_away_team_id, nba_game_type, match_method,
            CASE
                WHEN polymarket_game_start_time_utc IS NULL OR nba_scheduled_start_utc IS NULL THEN NULL
                ELSE EXTRACT(EPOCH FROM (polymarket_game_start_time_utc - nba_scheduled_start_utc))
            END,
            CASE
                WHEN polymarket_game_start_time_utc IS NULL OR nba_scheduled_start_utc IS NULL THEN false
                ELSE polymarket_game_start_time_utc = nba_scheduled_start_utc
            END,
            DATE '2023-12-18',
            DATE '2026-10-08',
            CASE
                WHEN nba_game_date IS NULL THEN NULL
                ELSE nba_game_date BETWEEN DATE '2023-12-18' AND DATE '2026-10-08'
            END,
            match_status,
            %s,
            notes
        FROM nba_crosswalk_stage
        """,
        (CROSSWALK_AUDIT_ID, "pass" if crosswalk_passed else "fail"),
    )
