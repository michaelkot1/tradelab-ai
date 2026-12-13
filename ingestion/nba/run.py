"""End-to-end NBA lake run. Resumable from /tmp/tradelab-nba-staging."""

from __future__ import annotations

import hashlib
import json
import urllib.request
from collections import defaultdict
from pathlib import Path
from typing import Any

import duckdb

from ingestion.db import connect as pg_connect
from ingestion.nba.crosswalk import assemble_crosswalk, crosswalk_gate, reconcile_pair_sets
from ingestion.nba.layout import curated_revision_id, gcs_uri, raw_object_name, source_revision_id
from ingestion.nba.pipeline import (
    STAGING,
    build_pin,
    catalog_entry,
    curate_record,
    date_range,
    discover_physical_files,
    download_physical,
    export_players,
    group_records,
    metadata_table_snapshot,
    validate_dataset,
)
from ingestion.nba.spec import (
    AUDIT_ID,
    BATCHES,
    BUCKET,
    DERIVED_VIEWS,
    DUCKDB_URL,
    EXCLUSION_REASONS,
    GITHUB_REPOSITORY,
    METADATA_URL,
    dataset_name,
    license_for,
    temporal_rules,
)
from ingestion.nba.storage import sha256_file, upload_bytes
from ingestion.nba.validate import sql_quote, temporal_class_for

ROOT = Path(__file__).resolve().parents[2]
WORKSPACE = ROOT.parent
DOCS = WORKSPACE / "docs" / "data_sources"


def _curl_bytes(url: str, destination: Path) -> bytes:
    destination.parent.mkdir(parents=True, exist_ok=True)
    # curl avoids the framework Python certificate store.
    import subprocess

    completed = subprocess.run(
        ["curl", "-fsSL", "--retry", "3", "-o", str(destination), url],
        check=False,
        capture_output=True,
        text=True,
    )
    if completed.returncode != 0:
        raise RuntimeError(completed.stderr.strip())
    return destination.read_bytes()


def _github_commit() -> dict[str, str]:
    request = urllib.request.Request(
        f"https://api.github.com/repos/{GITHUB_REPOSITORY}/commits/main",
        headers={"Accept": "application/vnd.github+json", "User-Agent": "tradelab-nba-ingest"},
    )
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            payload = json.loads(response.read().decode())
    except Exception:
        import subprocess

        completed = subprocess.run(
            ["curl", "-fsSL", "-A", "tradelab-nba-ingest", f"https://api.github.com/repos/{GITHUB_REPOSITORY}/commits/main"],
            check=True,
            capture_output=True,
            text=True,
        )
        payload = json.loads(completed.stdout)
    return {
        "sha": payload["sha"],
        "date": payload["commit"]["committer"]["date"],
        "message": payload["commit"]["message"].splitlines()[0],
    }


def _upload_record(record: dict[str, Any], object_name: str, content_type: str) -> dict[str, Any]:
    uploaded = upload_bytes(
        Path(record["local_path"]),
        object_name,
        sha256=record["sha256"],
        content_type=content_type,
    )
    record["gcs_object"] = object_name
    record["gcs_sha256"] = uploaded["sha256"]
    record["gcs_byte_size"] = uploaded["byte_size"]
    record["gcs_crc32c"] = uploaded["crc32c"]
    record["gcs_md5"] = uploaded["md5_b64"]
    record["gcs_decision"] = uploaded["decision"]
    return record


def _schema_fingerprint(conn) -> dict[str, Any]:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT table_name, column_name, data_type, udt_name, is_nullable
            FROM information_schema.columns
            WHERE table_schema = 'raw'
              AND table_name = ANY(%s)
            ORDER BY table_name, ordinal_position
            """,
            (
                [
                    "polymarket_nba_events",
                    "polymarket_nba_markets",
                    "lake_datasets",
                    "lake_files",
                    "dataset_imports",
                    "dataset_import_files",
                ],
            ),
        )
        columns = cur.fetchall()
        cur.execute(
            """
            SELECT dataset_name, source_revision, row_count, file_count, byte_size, status
            FROM raw.lake_datasets
            WHERE dataset_name LIKE 'polymarket%'
            ORDER BY dataset_name, source_revision
            """
        )
        lakes = cur.fetchall()
        cur.execute("SELECT count(*) FROM raw.polymarket_nba_events")
        events = cur.fetchone()[0]
        cur.execute("SELECT count(*) FROM raw.polymarket_nba_markets")
        markets = cur.fetchone()[0]
    return {"columns": columns, "polymarket_lake": lakes, "events": events, "markets": markets}


def _register(conn, summary: dict[str, Any]) -> None:
    from psycopg2.extras import Json, execute_values

    source_revision = summary["source_revision"]
    curated_revision = summary["curated_revision"]
    with conn.cursor() as cur:
        for dataset, validation in summary["validations"].items():
            records = summary["raw_groups"][dataset]
            source_key = records[0]["source_key"]
            name = dataset_name(dataset)
            seasons = [record["season_end_year"] for record in records if record["season_end_year"] is not None]
            cur.execute(
                """
                INSERT INTO raw.dataset_definitions (
                    dataset_name, source_dataset, source_key, layer, grain, description,
                    primary_key_columns, season_partitioned, season_end_year_min, season_end_year_max,
                    license_classification, source_url, column_inventory, coverage_note, missing_data_note
                ) VALUES (
                    %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 'footer_complete', %s, %s
                )
                ON CONFLICT (dataset_name) DO UPDATE SET
                    license_classification = EXCLUDED.license_classification,
                    column_inventory = EXCLUDED.column_inventory,
                    coverage_note = EXCLUDED.coverage_note,
                    missing_data_note = EXCLUDED.missing_data_note,
                    season_end_year_min = EXCLUDED.season_end_year_min,
                    season_end_year_max = EXCLUDED.season_end_year_max
                RETURNING dataset_definition_id
                """,
                (
                    name,
                    dataset,
                    "catalog" if dataset == "players" else source_key,
                    "catalog_table" if dataset == "players" else "raw_source_parquet",
                    validation["notes"][0] if False else summary["grains"][dataset],
                    summary["grains"][dataset],
                    list(summary["primary_keys"][dataset]),
                    bool(seasons),
                    min(seasons) if seasons else None,
                    max(seasons) if seasons else None,
                    license_for(source_key),
                    records[0].get("url"),
                    " ".join(validation["notes"]),
                    "Nulls are retained. Rows were not dropped or imputed.",
                ),
            )
            definition_id = cur.fetchone()[0]
            for column in validation["columns"]:
                cur.execute(
                    """
                    INSERT INTO raw.dataset_columns (
                        dataset_definition_id, column_name, sql_type, nullable, temporal_class, unit, definition
                    ) VALUES (%s, %s, %s, true, %s, NULL, %s)
                    ON CONFLICT (dataset_definition_id, column_name) DO UPDATE SET
                        sql_type = EXCLUDED.sql_type,
                        temporal_class = EXCLUDED.temporal_class,
                        definition = EXCLUDED.definition
                    """,
                    (
                        definition_id,
                        column["name"],
                        column["type"],
                        temporal_class_for(dataset, column["name"], column["type"]),
                        "Publisher column. Original values were not recoded.",
                    ),
                )
            for rule_name, rule in temporal_rules(dataset).items():
                cur.execute(
                    """
                    INSERT INTO raw.dataset_temporal_rules (
                        dataset_definition_id, use_name, allowed, predicate_sql, lag_rule
                    ) VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT (dataset_definition_id, use_name) DO UPDATE SET
                        allowed = EXCLUDED.allowed,
                        predicate_sql = EXCLUDED.predicate_sql,
                        lag_rule = EXCLUDED.lag_rule
                    """,
                    (
                        definition_id,
                        rule_name,
                        rule["allowed"],
                        rule["predicate_sql"],
                        rule["lag_rule"],
                    ),
                )
            relative = f"gs://{BUCKET}/raw/nba/revision={source_revision}/{source_key}/{dataset}/"
            cur.execute(
                """
                INSERT INTO raw.lake_datasets (
                    dataset_name, source_name, source_url, source_revision, license, snapshot_date,
                    relative_path, format, compression, row_count, file_count, byte_size,
                    schema_json, metadata, status, notes
                ) VALUES (
                    %s, 'llimllib/nba_data', %s, %s, %s, CURRENT_DATE,
                    %s, 'parquet', 'publisher', %s, %s, %s, %s, %s, %s, %s
                )
                ON CONFLICT (dataset_name, source_revision) DO UPDATE SET
                    row_count = EXCLUDED.row_count,
                    file_count = EXCLUDED.file_count,
                    byte_size = EXCLUDED.byte_size,
                    schema_json = EXCLUDED.schema_json,
                    metadata = EXCLUDED.metadata,
                    status = EXCLUDED.status,
                    notes = EXCLUDED.notes
                RETURNING dataset_id
                """,
                (
                    name,
                    records[0].get("url"),
                    source_revision,
                    license_for(source_key),
                    relative,
                    validation["footer_rows"],
                    len(records),
                    sum(record["byte_size"] for record in records),
                    Json(validation["columns"]),
                    Json({"publisher_parquet": records[0].get("publisher_parquet", True), "curated_revision": curated_revision}),
                    "integrity_verified" if validation["checks"]["source_checksum"]["result"] == "pass" and validation["checks"]["row_count"]["result"] == "pass" else "integrity_failed",
                    "Storage integrity is separate from research approval. overall_result is not pass while the license is restricted or unknown.",
                ),
            )
            lake_id = cur.fetchone()[0]
            for record in records:
                label = None if record["season_end_year"] is None else f"{record['season_end_year'] - 1}-{record['season_end_year'] % 100:02d}"
                cur.execute(
                    """
                    INSERT INTO raw.lake_files (
                        dataset_id, relative_path, source_season, sha256, byte_size, row_count
                    ) VALUES (%s, %s, %s, %s, %s, %s)
                    ON CONFLICT (dataset_id, relative_path) DO UPDATE SET
                        sha256 = EXCLUDED.sha256,
                        byte_size = EXCLUDED.byte_size,
                        row_count = EXCLUDED.row_count
                    RETURNING file_id
                    """,
                    (
                        lake_id,
                        gcs_uri(record["gcs_object"]),
                        label,
                        record["sha256"],
                        record["byte_size"],
                        record["footer_rows"],
                    ),
                )
                file_id = cur.fetchone()[0]
                cur.execute(
                    """
                    INSERT INTO raw.nba_file_partitions (
                        file_id, season_end_year, season_label, crc32c
                    ) VALUES (%s, %s, %s, %s)
                    ON CONFLICT (file_id) DO UPDATE SET
                        season_end_year = EXCLUDED.season_end_year,
                        season_label = EXCLUDED.season_label,
                        crc32c = EXCLUDED.crc32c
                    """,
                    (file_id, record["season_end_year"], label, record.get("gcs_crc32c")),
                )
            cur.execute(
                """
                INSERT INTO raw.dataset_validation_runs (
                    dataset_definition_id, lake_dataset_id, source_revision, curated_revision,
                    finished_at, overall_result, notes
                ) VALUES (%s, %s, %s, %s, now(), %s, %s)
                ON CONFLICT (dataset_definition_id, source_revision, curated_revision) DO UPDATE SET
                    overall_result = EXCLUDED.overall_result,
                    finished_at = now(),
                    notes = EXCLUDED.notes
                RETURNING validation_run_id
                """,
                (
                    definition_id,
                    lake_id,
                    source_revision,
                    curated_revision,
                    validation["overall_result"],
                    "Licensing gate fails for this revision. The dataset is not research-approved.",
                ),
            )
            run_id = cur.fetchone()[0]
            for check_name, check in validation["checks"].items():
                cur.execute(
                    """
                    INSERT INTO raw.dataset_validation_checks (
                        validation_run_id, check_name, result, observed, expected
                    ) VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT (validation_run_id, check_name) DO UPDATE SET
                        result = EXCLUDED.result,
                        observed = EXCLUDED.observed,
                        expected = EXCLUDED.expected
                    """,
                    (
                        run_id,
                        check_name,
                        check["result"],
                        Json(check.get("observed"), dumps=lambda value: json.dumps(value, default=str)),
                        Json(check.get("expected"), dumps=lambda value: json.dumps(value, default=str)),
                    ),
                )
            cur.execute(
                """
                INSERT INTO raw.dataset_research_approvals (validation_run_id, decision, reason)
                VALUES (%s, 'blocked', %s)
                """,
                (
                    run_id,
                    f"license_classification={license_for(source_key)}. Checksums do not approve modeling, live use, or pregame use.",
                ),
            )
        if summary.get("crosswalk_rows"):
            cur.execute(
                """
                CREATE TEMP TABLE nba_crosswalk_stage (
                    audit_id text,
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
                    price_window_start date,
                    price_window_end date,
                    match_status text,
                    notes text
                ) ON COMMIT DROP
                """
            )
            execute_values(
                cur,
                """
                INSERT INTO nba_crosswalk_stage (
                    audit_id, polymarket_event_id, polymarket_slug, polymarket_season_label,
                    polymarket_game_start_time_text, polymarket_game_start_time_utc,
                    nba_game_id, nba_season_end_year, nba_game_date, nba_scheduled_start_utc,
                    nba_home_team_id, nba_away_team_id, nba_game_type, match_method,
                    price_window_start, price_window_end, match_status, notes
                ) VALUES %s
                """,
                [
                    (
                        row["audit_id"],
                        row["polymarket_event_id"],
                        row["polymarket_slug"],
                        row["polymarket_season_label"],
                        row["polymarket_game_start_time_text"],
                        row["polymarket_game_start_time_utc"],
                        row["nba_game_id"],
                        row["nba_season_end_year"],
                        row["nba_game_date"],
                        row["nba_scheduled_start_utc"],
                        row["nba_home_team_id"],
                        row["nba_away_team_id"],
                        row["nba_game_type"],
                        row["match_method"],
                        row["price_window_start"],
                        row["price_window_end"],
                        row["match_status"],
                        row["notes"],
                    )
                    for row in summary["crosswalk_rows"]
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
                    CASE
                        WHEN polymarket_game_start_time_utc IS NULL OR nba_scheduled_start_utc IS NULL THEN NULL
                        ELSE EXTRACT(EPOCH FROM (polymarket_game_start_time_utc - nba_scheduled_start_utc))
                    END,
                    CASE
                        WHEN polymarket_game_start_time_utc IS NOT NULL
                         AND nba_scheduled_start_utc IS NOT NULL
                         AND polymarket_game_start_time_utc = nba_scheduled_start_utc THEN true
                        ELSE false
                    END,
                    price_window_start,
                    price_window_end,
                    CASE
                        WHEN nba_game_date IS NULL THEN NULL
                        ELSE nba_game_date BETWEEN price_window_start AND price_window_end
                    END,
                    match_status,
                    CASE WHEN match_status = 'high_confidence' THEN 'pass' ELSE 'not_run' END,
                    notes
                FROM nba_crosswalk_stage
                """
            )
    conn.commit()


def _load_crosswalk(schedule_glob: str, teams_glob: str) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    base = con.execute(f"SELECT count(*) FROM read_parquet({sql_quote(schedule_glob)})").fetchone()[0]
    con.execute(
        f"""
        CREATE TABLE schedule_joined AS
        SELECT
            CAST(s.game_id AS VARCHAR) AS game_id,
            s.game_date,
            s.start_time,
            CAST(s.home_team_id AS VARCHAR) AS home_team_id,
            CAST(s.away_team_id AS VARCHAR) AS away_team_id,
            s.game_type,
            s.season,
            h.nba_abbrev AS home_abbrev,
            a.nba_abbrev AS away_abbrev,
            h.is_nba AS home_is_nba,
            a.is_nba AS away_is_nba
        FROM read_parquet({sql_quote(schedule_glob)}) AS s
        LEFT JOIN read_parquet({sql_quote(teams_glob)}) AS h
          ON CAST(h.team_id AS VARCHAR) = CAST(s.home_team_id AS VARCHAR)
         AND h.season = s.season
        LEFT JOIN read_parquet({sql_quote(teams_glob)}) AS a
          ON CAST(a.team_id AS VARCHAR) = CAST(s.away_team_id AS VARCHAR)
         AND a.season = s.season
        """
    )
    joined = con.execute("SELECT count(*) FROM schedule_joined").fetchone()[0]
    if joined != base:
        raise RuntimeError(f"Schedule team join changed the row count from {base} to {joined}. Matching stopped.")
    schedule_columns = [row[0] for row in con.execute("DESCRIBE schedule_joined").fetchall()]
    schedule = [
        dict(zip(schedule_columns, row))
        for row in con.execute("SELECT * FROM schedule_joined").fetchall()
    ]
    team_columns = [row[0] for row in con.execute(f"DESCRIBE SELECT nba_abbrev, full_name, is_nba, team_id FROM read_parquet({sql_quote(teams_glob)})").fetchall()]
    teams = [
        dict(zip(team_columns, row))
        for row in con.execute(
            f"""
            SELECT DISTINCT nba_abbrev, full_name, is_nba, CAST(team_id AS VARCHAR) AS team_id
            FROM read_parquet({sql_quote(teams_glob)})
            """
        ).fetchall()
    ]
    con.close()
    pg = pg_connect()
    try:
        with pg.cursor() as cur:
            cur.execute("SELECT event_id, slug, title, is_game FROM raw.polymarket_nba_events")
            events = [
                {"event_id": event_id, "slug": slug, "title": title, "is_game": is_game}
                for event_id, slug, title, is_game in cur.fetchall()
            ]
            cur.execute(
                """
                SELECT event_id, game_start_time, game_start_time_utc, season, outcomes, question
                FROM raw.polymarket_nba_markets
                """
            )
            markets: dict[str, list[dict[str, Any]]] = defaultdict(list)
            for event_id, text, utc, season, outcomes, question in cur.fetchall():
                markets[event_id].append(
                    {
                        "game_start_time": text,
                        "game_start_time_utc": utc,
                        "season": season,
                        "outcomes": list(outcomes) if outcomes else None,
                        "question": question,
                    }
                )
    finally:
        pg.close()
    rows = assemble_crosswalk(schedule, events, markets, teams)
    reconciliation = reconcile_pair_sets(rows)
    reconciliation["schedule_rows"] = base
    reconciliation["crosswalk_rows"] = len(rows)
    return rows, crosswalk_gate(reconciliation) | {"observed": reconciliation, "result": crosswalk_gate(reconciliation)["result"]}


def run() -> dict[str, Any]:
    STAGING.mkdir(parents=True, exist_ok=True)
    commit = _github_commit()
    metadata_path = STAGING / "metadata.json"
    metadata_bytes = _curl_bytes(METADATA_URL, metadata_path)
    metadata_sha = hashlib.sha256(metadata_bytes).hexdigest()
    metadata = json.loads(metadata_bytes.decode())["datasets"]
    duckdb_path = STAGING / "nba.duckdb"
    _curl_bytes(DUCKDB_URL, duckdb_path)
    duckdb_sha = sha256_file(duckdb_path)
    table_bytes, table_rows = metadata_table_snapshot(duckdb_path)
    table_sha = hashlib.sha256(table_bytes).hexdigest()
    (STAGING / "metadata_table.json").write_bytes(table_bytes)
    if {row["dataset"] for row in table_rows} != set(metadata):
        raise RuntimeError("metadata.json datasets do not match the metadata table")
    physical = discover_physical_files(duckdb_path)
    print(f"physical files {len(physical)}", flush=True)
    downloaded = download_physical(physical)
    pin_body = build_pin(
        github_commit=commit["sha"],
        metadata_json_sha256=metadata_sha,
        metadata_table_sha256=table_sha,
        duckdb_sha256=duckdb_sha,
        files=downloaded,
    )
    source_revision = source_revision_id(pin_body)
    curated_revision = curated_revision_id(source_revision)
    print(f"source_revision {source_revision}", flush=True)
    players = export_players(duckdb_path, STAGING / "files" / "stats" / "players" / "data.parquet")
    import pyarrow.parquet as pq

    players["columns"] = [{"name": field.name, "type": str(field.type)} for field in pq.read_schema(players["local_path"])]
    downloaded.append(players)
    for record in downloaded:
        object_name = raw_object_name(source_revision, record["source_key"], record["dataset"], record["season_end_year"])
        print(f"upload raw {object_name}", flush=True)
        _upload_record(record, object_name, "application/vnd.apache.parquet")
    for label, path, content_type in (
        ("metadata.json", metadata_path, "application/json"),
        ("metadata_table.json", STAGING / "metadata_table.json", "application/json"),
        ("nba.duckdb", duckdb_path, "application/octet-stream"),
    ):
        upload_bytes(
            path,
            f"raw/nba/revision={source_revision}/_source/{label}",
            sha256=sha256_file(path),
            content_type=content_type,
        )
    groups = group_records(downloaded)
    curated_groups: dict[str, list[dict[str, Any]]] = {}
    for dataset, records in groups.items():
        curated_groups[dataset] = []
        for record in records:
            curated = curate_record(record, source_revision, curated_revision)
            object_name = curated["object"]
            print(f"upload curated {object_name}", flush=True)
            uploaded = upload_bytes(
                Path(curated["local_path"]),
                object_name,
                sha256=curated["sha256"],
                content_type="application/vnd.apache.parquet",
            )
            curated["gcs_crc32c"] = uploaded["crc32c"]
            curated["gcs_sha256"] = uploaded["sha256"]
            curated_groups[dataset].append(curated)
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    con.execute("SET memory_limit = '8GB'")
    games_glob = str(STAGING / "files" / "stats" / "games" / "season=*" / "data.parquet")
    schedule_glob = str(STAGING / "files" / "stats" / "schedule" / "season=*" / "data.parquet")
    teams_glob = str(STAGING / "files" / "stats" / "team_seasons" / "season=*" / "data.parquet")
    print("crosswalk", flush=True)
    crosswalk_rows, crosswalk = _load_crosswalk(schedule_glob, teams_glob)
    # crosswalk_gate already nested. Normalize.
    gate = {
        "result": crosswalk["result"],
        "observed": crosswalk["observed"],
        "expected": crosswalk["expected"],
    }
    validations = {}
    ranges = {}
    for dataset, records in groups.items():
        print(f"validate {dataset}", flush=True)
        validations[dataset] = validate_dataset(
            con,
            dataset,
            records,
            curated_groups[dataset],
            source_key=records[0]["source_key"],
            games_glob=games_glob,
            crosswalk=gate,
        )
        ranges[dataset] = date_range(con, records[0]["local_path"] if len(records) == 1 else str(Path(records[0]["local_path"]).parent.parent / "season=*" / "data.parquet"))
    con.close()
    from ingestion.nba.spec import GRAIN, PRIMARY_KEYS, TEMPORAL_CLASS

    summary = {
        "github": commit,
        "source_revision": source_revision,
        "curated_revision": curated_revision,
        "metadata_json_sha256": metadata_sha,
        "metadata_table_sha256": table_sha,
        "duckdb_sha256": duckdb_sha,
        "pin_body": pin_body,
        "raw_groups": groups,
        "validations": validations,
        "ranges": ranges,
        "crosswalk_rows": crosswalk_rows,
        "crosswalk": gate,
        "exclusions": EXCLUSION_REASONS,
        "derived_views": DERIVED_VIEWS,
        "grains": GRAIN,
        "primary_keys": PRIMARY_KEYS,
        "temporal_classes": TEMPORAL_CLASS,
        "metadata_table": table_rows,
    }
    print("postgres", flush=True)
    pg = pg_connect()
    before = _schema_fingerprint(pg)
    pg.commit()
    from db.migrate import apply_migrations

    applied = apply_migrations()
    after = _schema_fingerprint(pg)
    if before["columns"] != after["columns"] or before["events"] != after["events"] or before["markets"] != after["markets"] or before["polymarket_lake"] != after["polymarket_lake"]:
        pg.close()
        raise RuntimeError("Polymarket schema or row counts changed during the NBA migration")
    _register(pg, summary)
    pg.close()
    summary["migration_applied"] = applied
    summary["polymarket_unchanged"] = True
    _write_documents(summary)
    return summary


def _write_documents(summary: dict[str, Any]) -> None:
    pin_document = {
        "source_revision": summary["source_revision"],
        "curated_revision": summary["curated_revision"],
        "github_commit": summary["github"]["sha"],
        "github_commit_date": summary["github"]["date"],
        "metadata_json_sha256": summary["metadata_json_sha256"],
        "metadata_table_sha256": summary["metadata_table_sha256"],
        "nba_duckdb_sha256": summary["duckdb_sha256"],
        "metadata_json_gcs": gcs_uri(f"raw/nba/revision={summary['source_revision']}/_source/metadata.json"),
        "pin_body": summary["pin_body"],
        "players_parquet": "DuckDB export of the catalog players table. Not a publisher Parquet object. Excluded from the revision hash.",
    }
    (DOCS / "nba_source_pin.json").write_text(json.dumps(pin_document, indent=2) + "\n", encoding="utf-8")
    datasets = []
    for number, names in BATCHES.items():
        for dataset in names:
            if dataset not in summary["validations"]:
                continue
            entry = catalog_entry(dataset, summary["raw_groups"][dataset][0]["source_key"], summary["validations"][dataset], summary["raw_groups"][dataset])
            entry["batch"] = number
            entry["date_range"] = summary["ranges"].get(dataset, {})
            datasets.append(entry)
    for view in DERIVED_VIEWS:
        datasets.append(
            {
                "dataset_name": dataset_name(view),
                "source_dataset": view,
                "source_key": "stats",
                "layer": "derived_view",
                "grain": "Projection of player_season_stats. Not a physical file.",
                "description": EXCLUSION_REASONS[view],
                "primary_key": ["season", "season_type", "player_id"],
                "season_partitioned": True,
                "license_classification": "restricted",
                "research_approval": "blocked",
                "column_inventory": "dictionary_partial",
                "storage_dataset": "nba_player_season_stats",
                "uses": {
                    "pregame_prediction": {"allowed": False, "lag_rule": "Season projection leaks the season."},
                    "live_prediction": {"allowed": False, "lag_rule": "No event time."},
                    "postgame_analysis": {"allowed": True, "lag_rule": "Same rows as the season totals, rescaled."},
                    "historical_performance": {"allowed": False, "lag_rule": "Not a prior-game grain."},
                    "sportsbook_comparison": {"allowed": False, "lag_rule": "Not a betting table."},
                },
                "columns": [
                    {
                        "column_name": "player_id",
                        "sql_type": "string",
                        "definition": "Same identifier as player_season_stats. This view was not materialized.",
                    }
                ],
            }
        )
    catalog = {
        "catalog_status": "ingested_research_blocked",
        "applied": True,
        "research_approval_default": "blocked",
        "source_revision": summary["source_revision"],
        "curated_revision": summary["curated_revision"],
        "datasets": datasets,
        "exclusions": EXCLUSION_REASONS,
    }
    (DOCS / "nba_dataset_catalog.json").write_text(json.dumps(catalog, indent=2) + "\n", encoding="utf-8")
    lines = [
        "# NBA ingestion report",
        "",
        f"Source revision `{summary['source_revision']}`.",
        f"GitHub commit `{summary['github']['sha']}` ({summary['github']['date']}).",
        f"metadata.json sha256 `{summary['metadata_json_sha256']}`.",
        f"metadata table sha256 `{summary['metadata_table_sha256']}`.",
        f"nba.duckdb sha256 `{summary['duckdb_sha256']}`.",
        f"Curated revision `{summary['curated_revision']}`.",
        "",
        "Research approval is blocked. The licensing gate fails because the contract classifies these sources as restricted or unknown. Files were stored. They were not marked validated for modeling.",
        "",
        "## Crosswalk",
        "",
        "```json",
        json.dumps(summary["crosswalk"]["observed"], indent=2, default=str),
        "```",
        "",
        f"Crosswalk gate: **{summary['crosswalk']['result']}**.",
        "",
        "## Datasets",
        "",
    ]
    for dataset, validation in sorted(summary["validations"].items()):
        records = summary["raw_groups"][dataset]
        lines.append(
            f"- `{dataset}` batch {next(number for number, names in BATCHES.items() if dataset in names)}: "
            f"{validation['footer_rows']} rows, {sum(record['byte_size'] for record in records)} bytes, "
            f"{len(records)} files, overall `{validation['overall_result']}`, "
            f"dates {json.dumps(summary['ranges'].get(dataset, {}), default=str)}"
        )
    lines.extend(
        [
            "",
            "## Exclusions",
            "",
        ]
    )
    for name, reason in EXCLUSION_REASONS.items():
        lines.append(f"- `{name}`: {reason}")
    lines.extend(
        [
            "",
            "Polymarket tables were compared before and after migration and matched.",
            "",
            "Players has no publisher Parquet file. `nba.duckdb` is the raw catalog object. `stats/players/data.parquet` is a DuckDB export and is excluded from the source-revision hash.",
            "",
        ]
    )
    (DOCS / "nba_ingestion_report.md").write_text("\n".join(lines) + "\n", encoding="utf-8")


if __name__ == "__main__":
    run()
