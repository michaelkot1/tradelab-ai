"""Run the pinned NBA copy, curated layer, validation, and catalog registration."""

from __future__ import annotations

import json
from collections import defaultdict
from pathlib import Path
from typing import Any

import duckdb
import pyarrow.parquet as pq

from ingestion.db import connect as pg_connect
from ingestion.nba.crosswalk import build_crosswalk
from ingestion.nba.curated import write_curated
from ingestion.nba.lake import (
    STAGING,
    curated_object_name,
    download_inventory,
    ensure_duckdb,
    ensure_metadata,
    gcs_list,
    gcs_uri,
    github_commit,
    inventory_urls_from_views,
    load_progress,
    md5_b64_file,
    raw_object_name,
    save_progress,
    sha256_file,
    upload_many,
)
from ingestion.nba.lake import build_source_pin
from ingestion.nba.spec import (
    BUCKET,
    EXCLUSIONS,
    LICENSE_DECISION_NOTE,
    LICENSE_DECISION_ON,
    LICENSE_STATUS,
    catalog_datasets,
    curated_revision_id,
    physical_datasets,
)
from ingestion.nba.validate import validate_dataset

WORKSPACE = Path(__file__).resolve().parents[3]
DOCS = WORKSPACE / "docs" / "data_sources"


def _dump_views(duckdb_path: Path) -> Path:
    dest = STAGING / "view_sql"
    dest.mkdir(parents=True, exist_ok=True)
    connection = duckdb.connect()
    connection.execute("ATTACH ? AS src (READ_ONLY)", [str(duckdb_path)])
    rows = connection.execute(
        "SELECT view_name, sql FROM duckdb_views() WHERE database_name = 'src'"
    ).fetchall()
    connection.close()
    for name, sql in rows:
        (dest / f"{name}.sql").write_text(sql or "", encoding="utf-8")
    return dest


def _export_players(duckdb_path: Path) -> dict[str, Any]:
    dest = STAGING / "files" / "stats" / "players" / "data.parquet"
    dest.parent.mkdir(parents=True, exist_ok=True)
    connection = duckdb.connect()
    connection.execute("ATTACH ? AS src (READ_ONLY)", [str(duckdb_path)])
    count = connection.execute("SELECT count(*) FROM src.players").fetchone()[0]
    connection.execute(
        """
        COPY (
            SELECT player_id, name, first_season, last_season
            FROM src.players
            ORDER BY player_id
        ) TO ? (FORMAT PARQUET, COMPRESSION ZSTD)
        """,
        [str(dest)],
    )
    connection.close()
    footer = pq.read_metadata(dest).num_rows
    if footer != count:
        raise RuntimeError(f"players export has {footer} rows; catalog count is {count}")
    schema = [
        {"name": field.name, "type": str(field.type), "nullable": field.nullable}
        for field in pq.read_schema(dest)
    ]
    return {
        "url": None,
        "local_path": str(dest),
        "byte_size": dest.stat().st_size,
        "sha256": sha256_file(dest),
        "md5_b64": md5_b64_file(dest),
        "row_count": footer,
        "schema": schema,
        "source_dataset": "players",
        "source_key": "stats",
        "season_end_year": None,
        "publisher_parquet": False,
        "byte_origin": "duckdb_catalog_table_export",
    }


def _rows(connection: duckdb.DuckDBPyConnection, sql: str) -> list[dict[str, Any]]:
    cursor = connection.execute(sql)
    names = [item[0] for item in cursor.description]
    return [dict(zip(names, row)) for row in cursor.fetchall()]


def _crosswalk_inputs(schedule_glob: str, teams_glob: str) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    connection = duckdb.connect()
    connection.execute("SET TimeZone = 'UTC'")
    schedule = _rows(
        connection,
        f"""
        SELECT CAST(game_id AS VARCHAR) AS game_id, game_date, start_time,
               CAST(home_team_id AS VARCHAR) AS home_team_id,
               CAST(away_team_id AS VARCHAR) AS away_team_id,
               game_type, season
        FROM read_parquet('{schedule_glob}')
        """,
    )
    teams = _rows(
        connection,
        f"""
        SELECT season, CAST(team_id AS VARCHAR) AS team_id, nba_abbrev, full_name, is_nba
        FROM read_parquet('{teams_glob}')
        """,
    )
    connection.close()
    pg = pg_connect()
    try:
        with pg.cursor() as cur:
            cur.execute("SELECT event_id, slug, title, is_game FROM raw.polymarket_nba_events")
            events = {
                event_id: {"event_id": event_id, "slug": slug, "title": title, "is_game": is_game}
                for event_id, slug, title, is_game in cur.fetchall()
            }
            cur.execute(
                """
                SELECT event_id, game_start_time, game_start_time_utc, season, outcomes
                FROM raw.polymarket_nba_markets
                """
            )
            tips: dict[str, set] = defaultdict(set)
            texts: dict[str, set] = defaultdict(set)
            seasons: dict[str, set] = defaultdict(set)
            outcomes = []
            for event_id, text, utc, season, outcome_values in cur.fetchall():
                if utc is not None:
                    tips[event_id].add(utc)
                if text:
                    texts[event_id].add(text)
                if season:
                    seasons[event_id].add(season)
                if outcome_values and len(outcome_values) >= 2:
                    outcomes.append({"event_id": event_id, "outcomes": list(outcome_values)})
    finally:
        pg.close()
    event_rows = []
    for event in events.values():
        event_id = event["event_id"]
        if len(tips[event_id]) == 1:
            event["game_start_time_utc"] = next(iter(tips[event_id]))
        if len(texts[event_id]) == 1:
            event["game_start_time"] = next(iter(texts[event_id]))
        if len(seasons[event_id]) == 1:
            event["season"] = next(iter(seasons[event_id]))
        event_rows.append(event)
    return build_crosswalk(schedule, teams, event_rows, outcomes)


def _schema_fingerprint(conn) -> dict[str, Any]:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT table_name, column_name, data_type, is_nullable
            FROM information_schema.columns
            WHERE table_schema = 'raw'
              AND table_name = ANY(%s)
            ORDER BY 1, 2
            """,
            ([
                "polymarket_nba_events",
                "polymarket_nba_markets",
                "lake_datasets",
                "lake_files",
                "dataset_imports",
                "dataset_import_files",
            ],),
        )
        columns = cur.fetchall()
        cur.execute("SELECT count(*) FROM raw.polymarket_nba_events")
        events = cur.fetchone()[0]
        cur.execute("SELECT count(*) FROM raw.polymarket_nba_markets")
        markets = cur.fetchone()[0]
        cur.execute(
            """
            SELECT dataset_name, source_revision, row_count, status
            FROM raw.lake_datasets
            WHERE dataset_name LIKE 'polymarket%'
            ORDER BY 1, 2
            """
        )
        lakes = cur.fetchall()
    return {"columns": columns, "events": events, "markets": markets, "lakes": lakes}


def run() -> dict[str, Any]:
    commit = github_commit()
    metadata = ensure_metadata()
    duck = ensure_duckdb()
    urls = inventory_urls_from_views(_dump_views(Path(duck["local_path"])))
    print(f"publisher parquet files {len(urls)}", flush=True)
    download_inventory(urls)
    pin = build_source_pin(commit["sha"], urls)
    revision = pin["source_revision"]
    curated_revision = curated_revision_id(revision)
    print(f"source_revision {revision}", flush=True)
    progress = load_progress()
    grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for url in urls:
        item = dict(progress["files"][url])
        parsed_name = url.split("/")
        item["source_key"] = parsed_name[-4]
        item["source_dataset"] = parsed_name[-3]
        item["season_end_year"] = int(parsed_name[-2].split("=")[1])
        item["publisher_parquet"] = True
        grouped[item["source_dataset"]].append(item)
    players = _export_players(Path(duck["local_path"]))
    grouped["players"].append(players)

    raw_jobs = []
    for dataset, files in grouped.items():
        for item in files:
            object_name = raw_object_name(revision, item["source_key"], dataset, item["season_end_year"])
            item["object_name"] = object_name
            raw_jobs.append({
                "job_id": object_name,
                "local_path": item["local_path"],
                "object_name": object_name,
                "md5_b64": item["md5_b64"],
                "byte_size": item["byte_size"],
            })
    for label, record in (("metadata.json", metadata), ("nba.duckdb", duck)):
        object_name = f"raw/nba/revision={revision}/_source/{label}"
        raw_jobs.append({
            "job_id": object_name,
            "local_path": record["local_path"],
            "object_name": object_name,
            "md5_b64": record["md5_b64"],
            "byte_size": record["byte_size"],
            "content_type": "application/json" if label.endswith(".json") else "application/octet-stream",
        })
    existing = gcs_list(f"gs://{BUCKET}/raw/nba/revision={revision}/")
    uploaded = {item["object_name"]: item for item in upload_many(raw_jobs, existing)}
    for files in grouped.values():
        for item in files:
            item["gcs"] = uploaded[item["object_name"]]

    curated_grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    curated_jobs = []
    for dataset, files in grouped.items():
        for item in files:
            object_name = curated_object_name(
                curated_revision,
                f"nba_{dataset}",
                item["season_end_year"],
            )
            dest = STAGING / "curated-files" / object_name
            write_curated(
                Path(item["local_path"]),
                dest,
                dataset,
                revision,
                gcs_uri(item["object_name"]),
            )
            record = {
                "local_path": str(dest),
                "object_name": object_name,
                "byte_size": dest.stat().st_size,
                "md5_b64": md5_b64_file(dest),
                "sha256": sha256_file(dest),
                "row_count": pq.read_metadata(dest).num_rows,
                "season_end_year": item["season_end_year"],
            }
            curated_grouped[dataset].append(record)
            curated_jobs.append({
                "job_id": object_name,
                "local_path": record["local_path"],
                "object_name": object_name,
                "md5_b64": record["md5_b64"],
                "byte_size": record["byte_size"],
            })
    curated_existing = gcs_list(f"gs://{BUCKET}/curated/nba/revision={curated_revision}/")
    curated_uploaded = {item["object_name"]: item for item in upload_many(curated_jobs, curated_existing)}

    print("crosswalk", flush=True)
    crosswalk_rows, crosswalk_summary = _crosswalk_inputs(
        str(STAGING / "files" / "stats" / "schedule" / "season=*" / "data.parquet"),
        str(STAGING / "files" / "stats" / "team_seasons" / "season=*" / "data.parquet"),
    )
    games_paths = [item["local_path"] for item in grouped["games"]]
    validations = {}
    for spec in physical_datasets():
        dataset = spec["source_dataset"]
        print(f"validate {dataset}", flush=True)
        gcs_files = [
            {
                "object_name": item["object_name"],
                "md5_hash": item["gcs"]["md5_hash"],
                "expected_md5": item["md5_b64"],
                "byte_size": item["gcs"]["byte_size"],
                "expected_size": item["byte_size"],
            }
            for item in grouped[dataset]
        ]
        validations[dataset] = validate_dataset(
            dataset,
            grouped[dataset],
            curated_grouped[dataset],
            gcs_files,
            {
                "games": games_paths,
                "schedule": [item["local_path"] for item in grouped["schedule"]],
                "players": [item["local_path"] for item in grouped["players"]],
            } if dataset != "players" else None,
            crosswalk_summary,
            None,
        )
    progress["source_revision"] = revision
    progress["curated_revision"] = curated_revision
    progress["crosswalk_summary"] = crosswalk_summary
    save_progress(progress)
    _publish(commit, pin, revision, curated_revision, grouped, validations, crosswalk_rows, crosswalk_summary, curated_uploaded)
    return {"source_revision": revision, "curated_revision": curated_revision, "crosswalk": crosswalk_summary}


def _publish(commit, pin, revision, curated_revision, grouped, validations, crosswalk_rows, crosswalk_summary, curated_uploaded) -> None:
    pg = pg_connect()
    before = _schema_fingerprint(pg)
    pg.commit()
    from db.migrate import apply_migrations

    applied = apply_migrations()
    after = _schema_fingerprint(pg)
    if before != after:
        pg.close()
        raise RuntimeError("Polymarket schema, lake rows, or event counts changed")
    from psycopg2.extras import Json, execute_values

    with pg.cursor() as cur:
        for spec in catalog_datasets():
            dataset = spec["source_dataset"]
            if spec["layer"] == "derived_view":
                cur.execute(
                    """
                    INSERT INTO raw.dataset_definitions (
                        dataset_name, source_dataset, source_key, layer, grain, description,
                        primary_key_columns, season_partitioned, license_classification,
                        license_status, license_decision_on, license_decision_note,
                        data_quality_status, temporal_eligibility,
                        column_inventory, coverage_note, missing_data_note
                    ) VALUES (
                        %s, %s, %s, 'derived_view', %s, %s, %s, true, %s,
                        %s, %s, %s, 'pending', %s, 'dictionary_partial', %s, %s
                    )
                    ON CONFLICT (dataset_name) DO NOTHING
                    """,
                    (
                        spec["dataset_name"],
                        dataset,
                        spec["source_key"],
                        spec["grain"],
                        spec["description"],
                        spec["primary_key"],
                        spec["license_classification"],
                        LICENSE_STATUS,
                        LICENSE_DECISION_ON,
                        LICENSE_DECISION_NOTE,
                        spec["temporal_eligibility"],
                        "Derived view. Not copied as a second Parquet file.",
                        "Same files as player_season_stats.",
                    ),
                )
                continue
            validation = validations[dataset]
            files = grouped[dataset]
            seasons = [item["season_end_year"] for item in files if item["season_end_year"] is not None]
            cur.execute(
                """
                INSERT INTO raw.dataset_definitions (
                    dataset_name, source_dataset, source_key, layer, grain, description,
                    primary_key_columns, season_partitioned, season_end_year_min, season_end_year_max,
                    license_classification, license_status, license_decision_on, license_decision_note,
                    data_quality_status, temporal_eligibility, column_inventory, coverage_note, missing_data_note
                ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                ON CONFLICT (dataset_name) DO UPDATE SET
                    license_classification = EXCLUDED.license_classification,
                    license_status = EXCLUDED.license_status,
                    data_quality_status = EXCLUDED.data_quality_status,
                    temporal_eligibility = EXCLUDED.temporal_eligibility,
                    coverage_note = EXCLUDED.coverage_note
                RETURNING dataset_definition_id
                """,
                (
                    spec["dataset_name"],
                    dataset,
                    spec["source_key"],
                    spec["layer"],
                    spec["grain"],
                    spec["description"],
                    spec["primary_key"],
                    spec["season_partitioned"],
                    min(seasons) if seasons else None,
                    max(seasons) if seasons else None,
                    spec["license_classification"],
                    LICENSE_STATUS,
                    LICENSE_DECISION_ON,
                    LICENSE_DECISION_NOTE,
                    validation["data_quality_status"],
                    spec["temporal_eligibility"],
                    spec["column_inventory"],
                    spec["temporal_eligibility"],
                    "Nulls and source values were not repaired.",
                ),
            )
            definition_id = cur.fetchone()[0]
            quality_ok = validation["data_quality_status"] == "pass"
            overall = validation["overall_result"]
            status = "validated" if overall == "pass" else ("integrity_verified" if quality_ok else "not_validated")
            cur.execute(
                """
                INSERT INTO raw.lake_datasets (
                    dataset_name, source_name, source_url, source_revision, license,
                    snapshot_date, relative_path, format, compression, row_count, file_count,
                    byte_size, schema_json, metadata, status, notes
                ) VALUES (
                    %s, 'llimllib/nba_data', %s, %s, %s, CURRENT_DATE, %s, 'parquet', 'publisher',
                    %s, %s, %s, %s, %s, %s, %s
                )
                ON CONFLICT (dataset_name, source_revision) DO UPDATE SET
                    row_count = EXCLUDED.row_count,
                    status = EXCLUDED.status,
                    notes = EXCLUDED.notes
                RETURNING dataset_id
                """,
                (
                    spec["dataset_name"],
                    files[0].get("url"),
                    revision,
                    spec["license_classification"],
                    gcs_uri(str(Path(files[0]["object_name"]).parent)) + "/",
                    validation["row_count"],
                    len(files),
                    validation["byte_size"],
                    Json(files[0].get("schema") or []),
                    Json({
                        "curated_revision": curated_revision,
                        "publisher_parquet": files[0].get("publisher_parquet", True),
                        "temporal_eligibility": spec["temporal_eligibility"],
                        "research_approval": "blocked",
                    }),
                    status,
                    "Research approval stays blocked. A license or checksum pass does not approve pregame or live use.",
                ),
            )
            lake_id = cur.fetchone()[0]
            for item in files:
                label = None if item["season_end_year"] is None else f"{item['season_end_year'] - 1}-{item['season_end_year'] % 100:02d}"
                cur.execute(
                    """
                    INSERT INTO raw.lake_files (dataset_id, relative_path, source_season, sha256, byte_size, row_count)
                    VALUES (%s, %s, %s, %s, %s, %s)
                    ON CONFLICT (dataset_id, relative_path) DO UPDATE SET sha256 = EXCLUDED.sha256
                    RETURNING file_id
                    """,
                    (lake_id, gcs_uri(item["object_name"]), label, item["sha256"], item["byte_size"], item["row_count"]),
                )
                file_id = cur.fetchone()[0]
                cur.execute(
                    """
                    INSERT INTO raw.nba_file_partitions (file_id, season_end_year, season_label, crc32c)
                    VALUES (%s, %s, %s, %s)
                    ON CONFLICT (file_id) DO UPDATE SET crc32c = EXCLUDED.crc32c
                    """,
                    (file_id, item["season_end_year"], label, item["gcs"].get("crc32c_hash")),
                )
            cur.execute(
                """
                INSERT INTO raw.dataset_validation_runs (
                    dataset_definition_id, lake_dataset_id, source_revision, curated_revision,
                    finished_at, overall_result, notes
                ) VALUES (%s, %s, %s, %s, now(), %s, %s)
                ON CONFLICT (dataset_definition_id, source_revision, curated_revision) DO UPDATE SET
                    overall_result = EXCLUDED.overall_result,
                    finished_at = now()
                RETURNING validation_run_id
                """,
                (
                    definition_id,
                    lake_id,
                    revision,
                    curated_revision,
                    overall,
                    "Research approval is blocked even when license_status is approved.",
                ),
            )
            run_id = cur.fetchone()[0]
            for check in validation["checks"]:
                cur.execute(
                    """
                    INSERT INTO raw.dataset_validation_checks (validation_run_id, check_name, result, observed, expected)
                    VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT (validation_run_id, check_name) DO UPDATE SET result = EXCLUDED.result
                    """,
                    (
                        run_id,
                        check["check_name"],
                        check["result"],
                        Json(check.get("observed"), dumps=lambda value: json.dumps(value, default=str)),
                        Json(check.get("expected"), dumps=lambda value: json.dumps(value, default=str)),
                    ),
                )
            for use_name, rule in spec["uses"].items():
                cur.execute(
                    """
                    INSERT INTO raw.dataset_temporal_rules (dataset_definition_id, use_name, allowed, predicate_sql, lag_rule)
                    VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT (dataset_definition_id, use_name) DO NOTHING
                    """,
                    (definition_id, use_name, rule["allowed"], rule["predicate_sql"], rule["lag_rule"]),
                )
            cur.execute(
                """
                INSERT INTO raw.dataset_research_approvals (validation_run_id, decision, reason)
                VALUES (%s, 'blocked', %s)
                """,
                (run_id, "License status does not approve modeling. Temporal eligibility is separate."),
            )
        if crosswalk_rows:
            cur.execute(
                """
                CREATE TEMP TABLE nba_crosswalk_stage (
                    audit_id text, polymarket_event_id text, polymarket_slug text,
                    polymarket_season_label text, polymarket_game_start_time_text text,
                    polymarket_game_start_time_utc timestamptz, nba_game_id text,
                    nba_season_end_year integer, nba_game_date date, nba_scheduled_start_utc timestamptz,
                    nba_home_team_id text, nba_away_team_id text, nba_game_type text,
                    match_method text, price_window_start date, price_window_end date,
                    match_status text, notes text
                ) ON COMMIT DROP
                """
            )
            execute_values(
                cur,
                """
                INSERT INTO nba_crosswalk_stage VALUES %s
                """,
                [
                    (
                        row["audit_id"], row["polymarket_event_id"], row["polymarket_slug"],
                        row["polymarket_season_label"], row["polymarket_game_start_time_text"],
                        row["polymarket_game_start_time_utc"], row["nba_game_id"],
                        row["nba_season_end_year"], row["nba_game_date"], row["nba_scheduled_start_utc"],
                        row["nba_home_team_id"], row["nba_away_team_id"], row["nba_game_type"],
                        row["match_method"], row["price_window_start"], row["price_window_end"],
                        row["match_status"], row["notes"],
                    )
                    for row in crosswalk_rows
                ],
                page_size=500,
            )
            cur.execute(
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
                    audit_id, polymarket_event_id, polymarket_slug, polymarket_season_label,
                    polymarket_game_start_time_text, polymarket_game_start_time_utc,
                    nba_game_id, nba_season_end_year, nba_game_date, nba_scheduled_start_utc,
                    nba_home_team_id, nba_away_team_id, nba_game_type, match_method,
                    CASE WHEN polymarket_game_start_time_utc IS NULL OR nba_scheduled_start_utc IS NULL THEN NULL
                         ELSE EXTRACT(EPOCH FROM (polymarket_game_start_time_utc - nba_scheduled_start_utc)) END,
                    COALESCE(polymarket_game_start_time_utc = nba_scheduled_start_utc, false),
                    price_window_start, price_window_end,
                    CASE WHEN nba_game_date IS NULL THEN NULL
                         ELSE nba_game_date BETWEEN price_window_start AND price_window_end END,
                    match_status,
                    CASE WHEN match_status = 'high_confidence' THEN 'pass' ELSE 'not_run' END,
                    notes
                FROM nba_crosswalk_stage
                """
            )
    pg.commit()
    pg.close()
    lines = [
        "# NBA ingestion report",
        "",
        f"Source revision `{revision}`.",
        f"GitHub `{commit['sha']}` ({commit['date']}).",
        f"metadata.json sha256 `{pin['metadata_json_sha256']}`.",
        f"nba.duckdb sha256 `{pin['duckdb_sha256']}`.",
        f"Curated revision `{curated_revision}`.",
        f"Metadata snapshot object `{gcs_uri(f'raw/nba/revision={revision}/_source/metadata.json')}`.",
        "",
        "Research approval is blocked on every dataset. License status is recorded separately and does not approve pregame or live use.",
        "",
        "## Crosswalk",
        "",
        "```json",
        json.dumps(crosswalk_summary, indent=2, default=str),
        "```",
        "",
        "## Datasets",
        "",
    ]
    for dataset, validation in sorted(validations.items()):
        lines.append(
            f"- `{dataset}`: rows {validation['row_count']}, bytes {validation['byte_size']}, "
            f"quality `{validation['data_quality_status']}`, overall `{validation['overall_result']}`, "
            f"temporal `{validation['temporal_eligibility']}`"
        )
    lines.extend(["", "## Exclusions", ""])
    for item in EXCLUSIONS:
        lines.append(f"- `{item['name']}`: {item['reason']}")
    lines.extend([
        "",
        f"Migration applied: {applied}.",
        "Polymarket event, market, and lake rows were compared before and after the migration and matched.",
        "",
        "Derived views were not copied. `players` Parquet is a DuckDB export of the catalog table; `nba.duckdb` is the publisher bytes and is excluded from the file-checksum list inside the revision hash, while its own SHA-256 is part of that hash.",
        "",
        f"Curated objects uploaded: {len(curated_uploaded)}.",
        "",
    ])
    (DOCS / "nba_ingestion_report.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    (DOCS / "nba_source_pin.json").write_text(json.dumps({
        "source_revision": revision,
        "curated_revision": curated_revision,
        "github_commit": commit["sha"],
        "metadata_json_sha256": pin["metadata_json_sha256"],
        "duckdb_sha256": pin["duckdb_sha256"],
        "metadata_object": gcs_uri(f"raw/nba/revision={revision}/_source/metadata.json"),
        "duckdb_object": gcs_uri(f"raw/nba/revision={revision}/_source/nba.duckdb"),
    }, indent=2) + "\n", encoding="utf-8")
    print("wrote report", flush=True)
