"""Run the NBA lake copy, curated layer, validation, and catalog registration.

Resume skips a local or GCS object whose checksum already matched. A mismatched
object is never overwritten.
"""

from __future__ import annotations

import json
import sys
from collections import defaultdict
from pathlib import Path
from typing import Any

import duckdb

from ingestion.nba.crosswalk import build_crosswalk
from ingestion.nba.curated import write_curated
from ingestion.nba.lake import (
    STAGING,
    build_source_pin,
    curated_object_name,
    download_inventory,
    ensure_duckdb,
    gcs_list,
    gcs_uri,
    upload_bulk,
    github_commit,
    inventory_urls_from_views,
    load_progress,
    local_parquet_path,
    parse_parquet_url,
    raw_object_name,
    save_progress,
    sha256_file,
    _record_local,
)
from ingestion.nba.spec import (
    BUCKET,
    CURATED_TRANSFORM,
    LICENSE_DECISION_NOTE,
    LICENSE_DECISION_ON,
    LICENSE_STATUS,
    METADATA_URL,
    by_source_dataset,
    catalog_datasets,
    curated_revision_id,
    physical_datasets,
    season_label,
)
from ingestion.nba.validate import crosswalk_is_reconciled, validate_dataset

WORKSPACE = Path(__file__).resolve().parents[3]
DOCS = WORKSPACE / "docs" / "data_sources"
CLOCK_COLUMNS = ("start_time", "report_time", "fetched_at", "updated_at")


def _seed_metadata() -> None:
    dest = STAGING / "metadata.json"
    progress = load_progress()
    if dest.is_file() and METADATA_URL not in progress["files"]:
        progress.setdefault("files", {})
        progress["files"][METADATA_URL] = _record_local(METADATA_URL, dest, None)
        save_progress(progress)


def _check_inventory(urls: list[str]) -> dict[str, Any]:
    metadata = json.loads((STAGING / "metadata.json").read_text(encoding="utf-8"))["datasets"]
    found: dict[str, list[int]] = defaultdict(list)
    for url in urls:
        parsed = parse_parquet_url(url)
        found[parsed["source_dataset"]].append(parsed["season_end_year"])
    problems = []
    for name, row in metadata.items():
        seasons = sorted(found.get(name, []))
        expected = list(range(int(row["first_season"]), int(row["last_season"]) + 1))
        if seasons != expected:
            problems.append({"dataset": name, "expected": expected, "found": seasons})
    extra = sorted(set(found) - set(metadata))
    if extra:
        problems.append({"unexpected_datasets": extra})
    if problems:
        raise RuntimeError(f"Publisher inventory does not match metadata.json: {problems}")
    return metadata


def _export_players() -> Path:
    dest = STAGING / "files" / "catalog" / "players" / "data.parquet"
    if dest.is_file():
        return dest
    dest.parent.mkdir(parents=True, exist_ok=True)
    connection = duckdb.connect(database=":memory:")
    connection.execute("SET TimeZone = 'UTC'")
    duck_path = str(STAGING / "nba.duckdb").replace("'", "''")
    connection.execute(f"ATTACH '{duck_path}' AS src (READ_ONLY)")
    out = str(dest).replace("'", "''")
    connection.execute(f"COPY (SELECT * FROM src.players) TO '{out}' (FORMAT PARQUET, COMPRESSION ZSTD)")
    connection.close()
    return dest


def _clock_bounds(path: str, schema: list[dict[str, Any]]) -> tuple[Any, Any]:
    names = {column["name"] for column in schema}
    present = [column for column in CLOCK_COLUMNS if column in names]
    if not present:
        return None, None
    connection = duckdb.connect(database=":memory:")
    connection.execute("SET TimeZone = 'UTC'")
    quoted = path.replace("'", "''")
    selects = ", ".join(
        f'min("{column}") AS min_{column}, max("{column}") AS max_{column}' for column in present
    )
    row = connection.execute(f"SELECT {selects} FROM read_parquet('{quoted}')").fetchone()
    connection.close()
    values = [value for value in row if value is not None]
    if not values:
        return None, None
    return min(values), max(values)


def _curate_all(revision: str, file_records: list[dict[str, Any]], players: dict[str, Any]) -> list[dict[str, Any]]:
    curated_revision = curated_revision_id(revision)
    outputs = []
    jobs = list(file_records)
    for record in jobs:
        parsed = parse_parquet_url(record["url"])
        dest = (
            STAGING / "curated" / f"nba_{parsed['source_dataset']}"
            / f"season={parsed['season_end_year']}" / "part-000.parquet"
        )
        source_file = raw_object_name(revision, parsed["source_key"], parsed["source_dataset"], parsed["season_end_year"])
        if not dest.is_file():
            write_curated(Path(record["local_path"]), dest, parsed["source_dataset"], revision, source_file)
        outputs.append(_describe_curated(dest, parsed["source_dataset"], parsed["season_end_year"], curated_revision))
        if len(outputs) % 40 == 0:
            print(f"curated {len(outputs)} files", flush=True)
    players_dest = STAGING / "curated" / "nba_players" / "part-000.parquet"
    if not players_dest.is_file():
        write_curated(
            Path(players["local_path"]),
            players_dest,
            "players",
            revision,
            raw_object_name(revision, "catalog", "players", None),
        )
    outputs.append(_describe_curated(players_dest, "players", None, curated_revision))
    return outputs


def _describe_curated(path: Path, dataset: str, season: int | None, curated_revision: str) -> dict[str, Any]:
    from ingestion.nba.lake import md5_b64_file
    import pyarrow.parquet as pq

    handle = pq.ParquetFile(path)
    return {
        "source_dataset": dataset,
        "season_end_year": season,
        "local_path": str(path),
        "byte_size": path.stat().st_size,
        "row_count": int(handle.metadata.num_rows),
        "sha256": sha256_file(path),
        "md5_b64": md5_b64_file(path),
        "object_name": curated_object_name(curated_revision, f"nba_{dataset}", season),
    }


def _fetch_dicts(cursor, sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
    cursor.execute(sql, params)
    columns = [item[0] for item in cursor.description]
    return [dict(zip(columns, row)) for row in cursor.fetchall()]


def _crosswalk_inputs() -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    from ingestion.db import connect

    progress = load_progress()
    schedule_paths = []
    team_paths = []
    for url, record in progress["files"].items():
        if not url.endswith("/data.parquet"):
            continue
        parsed = parse_parquet_url(url)
        if parsed["source_dataset"] == "schedule":
            schedule_paths.append(record["local_path"])
        elif parsed["source_dataset"] == "team_seasons":
            team_paths.append(record["local_path"])
    connection = duckdb.connect(database=":memory:")
    connection.execute("SET TimeZone = 'UTC'")

    def read(paths: list[str], columns: str) -> list[dict[str, Any]]:
        quoted = "[" + ", ".join("'" + path.replace("'", "''") + "'" for path in paths) + "]"
        cursor = connection.execute(f"SELECT {columns} FROM read_parquet({quoted}, union_by_name = true)")
        names = [item[0] for item in cursor.description]
        return [dict(zip(names, row)) for row in cursor.fetchall()]

    schedule = read(schedule_paths, "season, game_id, game_date, start_time, game_type, home_team_id, away_team_id, neutral_site")
    teams = read(team_paths, "season, team_id, nba_abbrev, full_name, is_nba")
    connection.close()
    pg = connect()
    try:
        with pg.cursor() as cursor:
            events = _fetch_dicts(
                cursor,
                """
                SELECT DISTINCT ON (event.event_id)
                    event.event_id, event.slug, event.title, event.is_game,
                    market.game_start_time, market.game_start_time_utc, market.season
                FROM raw.polymarket_nba_events AS event
                LEFT JOIN raw.polymarket_nba_markets AS market
                  ON market.event_id = event.event_id
                ORDER BY event.event_id, market.game_start_time_utc NULLS LAST
                """,
            )
            outcomes = _fetch_dicts(
                cursor,
                """
                SELECT event_id, outcomes
                FROM raw.polymarket_nba_markets
                WHERE market_type IN ('moneyline', 'moneyline_legacy')
                """,
            )
    finally:
        pg.close()
    return schedule, teams, events, outcomes


def _schema_fingerprint(cursor) -> str:
    cursor.execute(
        """
        SELECT md5(string_agg(
            table_name || '|' || column_name || '|' || data_type || '|' || is_nullable,
            ',' ORDER BY table_name, ordinal_position
        ))
        FROM information_schema.columns
        WHERE table_schema = 'raw'
          AND table_name IN (
              'polymarket_nba_events', 'polymarket_nba_markets',
              'lake_datasets', 'lake_files', 'dataset_imports', 'dataset_import_files'
          )
        """
    )
    return cursor.fetchone()[0]


def _polymarket_counts(cursor) -> dict[str, Any]:
    cursor.execute(
        """
        SELECT
            (SELECT count(*) FROM raw.polymarket_nba_events) AS events,
            (SELECT count(*) FROM raw.polymarket_nba_markets) AS markets,
            (SELECT count(*) FROM raw.lake_datasets) AS lake_datasets
        """
    )
    events, markets, lake_datasets = cursor.fetchone()
    cursor.execute(
        """
        SELECT dataset_name, source_revision, row_count, status
        FROM raw.lake_datasets
        WHERE dataset_name LIKE 'polymarket%'
        ORDER BY dataset_name
        """
    )
    return {
        "events": events,
        "markets": markets,
        "lake_datasets": lake_datasets,
        "polymarket_rows": [list(row) for row in cursor.fetchall()],
    }


def _write_outputs(payload: dict[str, Any]) -> None:
    DOCS.mkdir(parents=True, exist_ok=True)
    pin_path = DOCS / "nba_source_pin.json"
    pin_path.write_text(json.dumps(payload["pin_document"], indent=2, sort_keys=True) + "\n", encoding="utf-8")
    snapshot = STAGING / "metadata.json"
    (DOCS / "nba_metadata_snapshot.json").write_bytes(snapshot.read_bytes())
    catalog = _catalog_document(payload)
    (DOCS / "nba_dataset_catalog.json").write_text(json.dumps(catalog, indent=2, default=str) + "\n", encoding="utf-8")
    (DOCS / "nba_ingestion_report.md").write_text(_report(payload), encoding="utf-8")
    summary = {
        "source_revision": payload["source_revision"],
        "curated_revision": payload["curated_revision"],
        "crosswalk": payload["crosswalk_summary"],
        "datasets": [
            {
                "dataset": item["source_dataset"],
                "rows": item["row_count"],
                "bytes": item["byte_size"],
                "data_quality_status": item["data_quality_status"],
                "overall_result": item["overall_result"],
                "temporal_eligibility": item["temporal_eligibility"],
                "license_status": item["license_status"],
                "research_approval": "blocked",
                "gates": {check["check_name"]: check["result"] for check in item["checks"]},
            }
            for item in payload["validations"]
        ],
    }
    (DOCS / "nba_validation_summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")


def _catalog_document(payload: dict[str, Any]) -> dict[str, Any]:
    results = {item["source_dataset"]: item for item in payload["validations"]}
    datasets = []
    for spec in catalog_datasets():
        result = results.get(spec["source_dataset"])
        coverage = None
        if result:
            coverage = next(item for item in result["checks"] if item["check_name"] == "season_date_coverage")["observed"]
        datasets.append({
            "dataset_name": spec["dataset_name"],
            "source_dataset": spec["source_dataset"],
            "source_key": spec["source_key"],
            "layer": spec["layer"],
            "grain": spec["grain"],
            "description": spec["description"],
            "primary_key": spec["primary_key"],
            "season_partitioned": spec["season_partitioned"],
            "license_status": LICENSE_STATUS,
            "license_decision_on": LICENSE_DECISION_ON,
            "data_quality_status": None if result is None else result["data_quality_status"],
            "temporal_eligibility": spec["temporal_eligibility"],
            "research_approval": "blocked",
            "column_inventory": spec["column_inventory"],
            "batch": spec["batch"],
            "row_count": None if result is None else result["row_count"],
            "byte_size": None if result is None else result["byte_size"],
            "overall_result": None if result is None else result["overall_result"],
            "coverage": coverage,
            "uses": spec["uses"],
        })
    return {
        "catalog_status": "ingested",
        "applied": True,
        "research_approval_default": "blocked",
        "license_decision": {
            "license_status": LICENSE_STATUS,
            "decided_on": LICENSE_DECISION_ON,
            "note": LICENSE_DECISION_NOTE,
        },
        "source_revision": payload["source_revision"],
        "curated_revision": payload["curated_revision"],
        "curated_transform": CURATED_TRANSFORM,
        "github_commit": payload["github"]["sha"],
        "metadata_json_sha256": payload["metadata_sha256"],
        "crosswalk": payload["crosswalk_summary"],
        "exclusions": payload["exclusions"],
        "datasets": datasets,
    }


def _report(payload: dict[str, Any]) -> str:
    lines = [
        "# NBA ingestion report",
        "",
        f"Source revision `{payload['source_revision']}`.",
        f"GitHub commit `{payload['github']['sha']}` ({payload['github']['date']}).",
        f"metadata.json SHA-256 `{payload['metadata_sha256']}`.",
        f"nba.duckdb SHA-256 `{payload['duckdb_sha256']}`.",
        f"Curated revision `{payload['curated_revision']}` (`{CURATED_TRANSFORM}`).",
        "",
        "License status is **approved** for every in-scope publisher dataset by user confirmation on 2026-12-12.",
        "That approval does not set data quality, does not approve pregame or live use, and does not make research_approval approved.",
        "",
        "## Exclusions",
        "",
    ]
    for item in payload["exclusions"]:
        lines.append(f"- `{item['name']}`: {item['reason']}")
    lines.extend(["", "## Datasets", ""])
    lines.append("| Dataset | Batch | Rows | Bytes | Quality | Overall | Temporal eligibility |")
    lines.append("| --- | --- | ---: | ---: | --- | --- | --- |")
    specs = {item["source_dataset"]: item for item in physical_datasets()}
    for result in payload["validations"]:
        spec = specs[result["source_dataset"]]
        lines.append(
            f"| `{result['source_dataset']}` | {spec['batch']} | {result['row_count']} | {result['byte_size']} | "
            f"{result['data_quality_status']} | {result['overall_result']} | `{result['temporal_eligibility']}` |"
        )
    lines.extend(["", "## Gates", ""])
    for result in payload["validations"]:
        failed = [f"{check['check_name']}={check['result']}" for check in result["checks"] if check["result"] != "pass"]
        lines.append(f"- `{result['source_dataset']}`: " + (", ".join(failed) if failed else "all gates pass"))
    summary = payload["crosswalk_summary"]
    lines.extend([
        "",
        "## Crosswalk",
        "",
        "Set A is in-window pair-slug matches. Set B is pair-slug matches with equal scheduled starts, not limited to the window. They are not treated as the same events.",
        "",
        f"- Pair-slug matched events: {summary.get('pair_slug_matched_events')}",
        f"- Set A: {summary.get('set_a_in_window_pair_slug')}",
        f"- Set B: {summary.get('set_b_exact_scheduled_start')}",
        f"- Intersection: {summary.get('intersection')}",
        f"- Only A: {summary.get('only_a')}",
        f"- Only B: {summary.get('only_b')}",
        f"- High confidence: {summary.get('high_confidence')} (expected {summary.get('high_confidence_expected')})",
        f"- High-confidence distinct events / games: {summary.get('high_confidence_events')} / {summary.get('high_confidence_games')}",
        f"- Candidate unresolved rows: {summary.get('candidate_unresolved')}",
        f"- Rejected ambiguous rows: {summary.get('rejected_ambiguous')}",
        f"- Unmatched Polymarket: {summary.get('unmatched_polymarket')}",
        f"- Unmatched NBA: {summary.get('unmatched_nba')}",
        "",
        "Equal scheduled starts are not actual tip-off timestamps. Game-clock seconds were not converted to UTC.",
        "",
        "## Storage",
        "",
        f"- Raw objects: {payload['raw_object_count']} ({payload['raw_bytes']} bytes)",
        f"- Curated objects: {payload['curated_object_count']} ({payload['curated_bytes']} bytes)",
        f"- GCS raw prefix: `gs://{BUCKET}/raw/nba/revision={payload['source_revision']}/`",
        f"- GCS curated prefix: `gs://{BUCKET}/curated/nba/revision={payload['curated_revision']}/`",
        "",
        "## Polymarket schema",
        "",
        f"Column fingerprint before `{payload['polymarket_before']['fingerprint']}` and after `{payload['polymarket_after']['fingerprint']}`.",
        f"Event rows before/after: {payload['polymarket_before']['counts']['events']} / {payload['polymarket_after']['counts']['events']}.",
        f"Market rows before/after: {payload['polymarket_before']['counts']['markets']} / {payload['polymarket_after']['counts']['markets']}.",
        "",
        "## Incomplete or failed",
        "",
    ])
    incomplete = [item for item in payload["validations"] if item["overall_result"] != "pass"]
    if incomplete:
        lines.append("These datasets are stored and checksum-verified where the source_checksum gate passed. They are not marked validated.")
        for item in incomplete:
            lines.append(f"- `{item['source_dataset']}` overall `{item['overall_result']}`, quality `{item['data_quality_status']}`.")
    else:
        lines.append("Every in-scope physical dataset passed all 14 gates. Research approval remains blocked.")
    lines.extend([
        "",
        "Players has no publisher Parquet. `catalog/nba.duckdb` is the byte copy. `catalog/players/data.parquet` is a DuckDB export of that table, not a publisher object.",
        "",
        "Resume: rerun `python scripts/ingest_nba_lake.py` from `tradelab-ai`. Local files under `/tmp/tradelab-nba-staging` with a matching SHA-256 are not downloaded again. GCS objects with a matching MD5 and size are not overwritten.",
        "",
    ])
    return "\n".join(lines)


def run() -> dict[str, Any]:
    _seed_metadata()
    github = github_commit()
    view_dir = STAGING / "view_sql"
    urls = inventory_urls_from_views(view_dir)
    metadata = _check_inventory(urls)
    print(f"downloading {len(urls)} publisher files", flush=True)
    download_inventory(urls)
    duck = ensure_duckdb()
    players_path = _export_players()
    progress = load_progress()
    players = _record_local("catalog:players", players_path, None)
    progress["files"]["catalog:players"] = players
    save_progress(progress)
    pin = build_source_pin(github["sha"], urls)
    revision = pin["source_revision"]
    curated_revision = curated_revision_id(revision)
    print(f"source revision {revision}", flush=True)
    file_records = [progress["files"][url] | parse_parquet_url(url) for url in urls]
    for record in file_records:
        record["schema"] = progress["files"][record["url"]].get("schema")
    curated = _curate_all(revision, file_records, players)
    raw_jobs = []
    for record in file_records:
        parsed = parse_parquet_url(record["url"])
        raw_jobs.append({
            "job_id": record["url"],
            "local_path": record["local_path"],
            "object_name": raw_object_name(revision, parsed["source_key"], parsed["source_dataset"], parsed["season_end_year"]),
            "md5_b64": record["md5_b64"],
            "byte_size": record["byte_size"],
        })
    raw_jobs.append({
        "job_id": "players",
        "local_path": str(players_path),
        "object_name": raw_object_name(revision, "catalog", "players", None),
        "md5_b64": players["md5_b64"],
        "byte_size": players["byte_size"],
    })
    duck_job = {
        "job_id": "duckdb",
        "local_path": str(STAGING / "nba.duckdb"),
        "object_name": f"raw/nba/revision={revision}/catalog/nba.duckdb",
        "md5_b64": duck["md5_b64"],
        "byte_size": duck["byte_size"],
        "content_type": "application/octet-stream",
    }
    pin_dir = STAGING / "pin"
    pin_dir.mkdir(parents=True, exist_ok=True)
    canonical_path = pin_dir / "source_pin_canonical.json"
    canonical_path.write_bytes(pin["canonical_bytes"].encode("utf-8"))
    document = {
        "source_revision": revision,
        "curated_revision": curated_revision,
        "curated_transform": CURATED_TRANSFORM,
        "github_commit": github["sha"],
        "github_commit_date": github["date"],
        "metadata_json_sha256": pin["metadata_json_sha256"],
        "metadata_url": METADATA_URL,
        "duckdb_sha256": pin["duckdb_sha256"],
        "license_status": LICENSE_STATUS,
        "license_decision_on": LICENSE_DECISION_ON,
        "license_decision_note": LICENSE_DECISION_NOTE,
        "files": pin["files"],
    }
    pin_path = pin_dir / "source_pin.json"
    pin_path.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
    meta_path = STAGING / "metadata.json"
    text_jobs = [
        (canonical_path, f"raw/nba/revision={revision}/_pin/source_pin_canonical.json"),
        (pin_path, f"raw/nba/revision={revision}/_pin/source_pin.json"),
        (meta_path, f"raw/nba/revision={revision}/_pin/metadata.json"),
    ]
    for path, object_name in text_jobs:
        from ingestion.nba.lake import md5_b64_file

        raw_jobs.append({
            "job_id": object_name,
            "local_path": str(path),
            "object_name": object_name,
            "md5_b64": md5_b64_file(path),
            "byte_size": path.stat().st_size,
            "content_type": "application/json",
        })
    raw_jobs.append(duck_job)
    print(f"uploading {len(raw_jobs)} raw objects", flush=True)
    existing_raw = gcs_list(gcs_uri(f"raw/nba/revision={revision}/"))
    raw_uploaded = upload_bulk(raw_jobs, existing_raw)
    curated_jobs = [
        {
            "job_id": item["object_name"],
            "local_path": item["local_path"],
            "object_name": item["object_name"],
            "md5_b64": item["md5_b64"],
            "byte_size": item["byte_size"],
        }
        for item in curated
    ]
    print(f"uploading {len(curated_jobs)} curated objects", flush=True)
    existing_curated = gcs_list(gcs_uri(f"curated/nba/revision={curated_revision}/"))
    curated_uploaded = upload_bulk(curated_jobs, existing_curated)
    uploaded_by_name = {item["object_name"]: item for item in raw_uploaded}
    gcs_by_dataset: dict[str, list[dict[str, Any]]] = defaultdict(list)
    files_by_dataset: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for record in file_records:
        parsed = parse_parquet_url(record["url"])
        object_name = raw_object_name(revision, parsed["source_key"], parsed["source_dataset"], parsed["season_end_year"])
        uploaded = uploaded_by_name[object_name]
        files_by_dataset[parsed["source_dataset"]].append({
            **record,
            "season_end_year": parsed["season_end_year"],
            "object_name": object_name,
        })
        gcs_by_dataset[parsed["source_dataset"]].append({
            **uploaded,
            "expected_md5": record["md5_b64"],
            "expected_size": record["byte_size"],
        })
    players_object = raw_object_name(revision, "catalog", "players", None)
    files_by_dataset["players"].append({
        **players,
        "season_end_year": None,
        "schema": players["schema"],
        "object_name": players_object,
        "local_path": str(players_path),
    })
    gcs_by_dataset["players"].append({
        **uploaded_by_name[players_object],
        "expected_md5": players["md5_b64"],
        "expected_size": players["byte_size"],
    })
    curated_by_dataset: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for item in curated:
        curated_by_dataset[item["source_dataset"]].append(item)
    reference = {
        "games": [item["local_path"] for item in files_by_dataset["games"]],
        "schedule": [item["local_path"] for item in files_by_dataset["schedule"]],
        "players": [str(players_path)],
    }
    print("validating", flush=True)
    validations = []
    for spec in physical_datasets():
        name = spec["source_dataset"]
        validations.append(validate_dataset(
            name,
            files_by_dataset[name],
            curated_by_dataset[name],
            gcs_by_dataset[name],
            reference,
            None,
            None if name == "players" else metadata.get(name),
        ))
    print("crosswalk", flush=True)
    schedule, teams, events, outcomes = _crosswalk_inputs()
    crosswalk_rows, crosswalk_summary = build_crosswalk(schedule, teams, events, outcomes)
    for result in validations:
        replacement = []
        for check in result["checks"]:
            if check["check_name"] == "crosswalk_reconciliation":
                from ingestion.nba.validate import _crosswalk

                replacement.append(_crosswalk(crosswalk_summary, result["source_dataset"]))
            else:
                replacement.append(check)
        result["checks"] = replacement
        quality_names = {
            "source_checksum", "row_count", "schema_type", "primary_key_uniqueness",
            "identifier_referential", "season_date_coverage", "null_missing",
            "value_range_unit", "duplicate_fanout", "source_curated_reconciliation",
            "known_gaps_documented",
        }
        by_name = {item["check_name"]: item["result"] for item in result["checks"]}
        result["data_quality_status"] = "pass" if all(by_name[name] in {"pass", "pass_with_exception"} for name in quality_names) else "fail"
        result["overall_result"] = "pass" if all(result_name in {"pass", "pass_with_exception"} for result_name in by_name.values()) else "fail"
    from ingestion.db import connect
    from db.migrate import apply_migrations

    pg = connect()
    try:
        with pg.cursor() as cursor:
            before = {"fingerprint": _schema_fingerprint(cursor), "counts": _polymarket_counts(cursor)}
        pg.commit()
    finally:
        pg.close()
    apply_migrations()
    lake_payload = _lake_payload(revision, files_by_dataset, gcs_by_dataset, validations, metadata)
    register_payload = {
        "source_revision": revision,
        "curated_revision": curated_revision,
        "validations": validations,
        "schemas": {
            name: _union_schema(files)
            for name, files in files_by_dataset.items()
        },
        "lake_datasets": lake_payload,
        "crosswalk_rows": crosswalk_rows,
        "crosswalk_passed": crosswalk_is_reconciled(crosswalk_summary),
    }
    pg = connect()
    try:
        from ingestion.nba.register import register

        register(pg, register_payload)
        with pg.cursor() as cursor:
            after = {"fingerprint": _schema_fingerprint(cursor), "counts": _polymarket_counts(cursor)}
        pg.commit()
    finally:
        pg.close()
    if before["fingerprint"] != after["fingerprint"]:
        raise RuntimeError("Polymarket or lake table columns changed.")
    if before["counts"]["events"] != after["counts"]["events"] or before["counts"]["markets"] != after["counts"]["markets"]:
        raise RuntimeError("Polymarket event or market row counts changed.")
    if before["counts"]["polymarket_rows"] != after["counts"]["polymarket_rows"]:
        raise RuntimeError("Existing Polymarket lake dataset rows changed.")
    from ingestion.nba.spec import EXCLUSIONS

    payload = {
        "source_revision": revision,
        "curated_revision": curated_revision,
        "github": github,
        "metadata_sha256": pin["metadata_json_sha256"],
        "duckdb_sha256": pin["duckdb_sha256"],
        "pin_document": document,
        "validations": validations,
        "crosswalk_summary": crosswalk_summary,
        "exclusions": list(EXCLUSIONS),
        "raw_object_count": len(raw_uploaded),
        "raw_bytes": sum(int(item["byte_size"]) for item in raw_uploaded),
        "curated_object_count": len(curated_uploaded),
        "curated_bytes": sum(int(item["byte_size"]) for item in curated_uploaded),
        "polymarket_before": before,
        "polymarket_after": after,
    }
    _write_outputs(payload)
    print(json.dumps({
        "source_revision": revision,
        "curated_revision": curated_revision,
        "datasets": len(validations),
        "overall_fail": sum(1 for item in validations if item["overall_result"] != "pass"),
        "crosswalk": crosswalk_summary,
    }, default=str), flush=True)
    return payload


def _union_schema(files: list[dict[str, Any]]) -> list[dict[str, Any]]:
    found: dict[str, dict[str, Any]] = {}
    for item in files:
        for column in item.get("schema") or []:
            found.setdefault(column["name"], column)
    return list(found.values())


def _lake_payload(revision, files_by_dataset, gcs_by_dataset, validations, metadata) -> list[dict[str, Any]]:
    results = {item["source_dataset"]: item for item in validations}
    payload = []
    for spec in physical_datasets():
        name = spec["source_dataset"]
        result = results[name]
        files = []
        mins = []
        maxs = []
        for item in files_by_dataset[name]:
            gcs = next(row for row in gcs_by_dataset[name] if row["object_name"] == item["object_name"])
            minimum, maximum = _clock_bounds(item["local_path"], item.get("schema") or [])
            if minimum is not None:
                mins.append(minimum)
            if maximum is not None:
                maxs.append(maximum)
            season = item.get("season_end_year")
            files.append({
                "relative_path": gcs["gcs_uri"],
                "source_season": None if season is None else season_label(int(season)),
                "season_end_year": season,
                "season_label": None if season is None else season_label(int(season)),
                "sha256": item["sha256"],
                "byte_size": item["byte_size"],
                "row_count": item["row_count"],
                "min_timestamp_utc": minimum,
                "max_timestamp_utc": maximum,
                "crc32c": gcs.get("crc32c_hash"),
                "source_updated_at": None if name == "players" else metadata.get(name, {}).get("updated"),
            })
        prefix = gcs_uri(raw_object_name(revision, spec["source_key"], name, None).rsplit("/", 1)[0] + "/")
        payload.append({
            "dataset_name": spec["dataset_name"],
            "source_url": METADATA_URL if name != "players" else "https://basketball-data.billmill.org/nba/nba.duckdb",
            "relative_path": prefix,
            "row_count": result["row_count"],
            "file_count": len(files),
            "byte_size": result["byte_size"],
            "min_timestamp_utc": min(mins) if mins else None,
            "max_timestamp_utc": max(maxs) if maxs else None,
            "schema_json": files_by_dataset[name][0].get("schema") or [],
            "metadata": {
                "license_status": LICENSE_STATUS,
                "license_decision_on": LICENSE_DECISION_ON,
                "data_quality_status": result["data_quality_status"],
                "temporal_eligibility": result["temporal_eligibility"],
                "research_approval": "blocked",
                "curated_revision": curated_revision_id(revision),
                "origin": "duckdb_catalog_export" if name == "players" else "publisher_parquet",
            },
            "status": "validated" if result["overall_result"] == "pass" else "not_validated",
            "notes": (
                f"license_status approved on {LICENSE_DECISION_ON}. "
                f"data_quality_status={result['data_quality_status']}. "
                f"temporal_eligibility={result['temporal_eligibility']}. "
                "Research approval is blocked."
            ),
            "files": files,
        })
    return payload


def main() -> None:
    try:
        run()
    except Exception as exc:
        print(str(exc), file=sys.stderr)
        raise


if __name__ == "__main__":
    main()
