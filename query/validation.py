"""Permanent, read-only validation of NBA scheduled times and the crosswalk.

Nothing here writes to PostgreSQL, GCS, Parquet, or the crosswalk. Original
timestamps and dates are only read and compared. Three separate ideas stay
separate:

* game identity confidence (``match_status`` and its one-to-one structure),
* scheduled-time agreement (instant equality of two scheduled starts), and
* actual tip-off, which is absent. ``actual_start_time_utc`` is never created.

Run it from ``tradelab-ai``::

    python3 -m query.validation schedule --output ../docs/data_sources/nba_schedule_eastern_date_validation.json
    python3 -m query.validation crosswalk
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence
from zoneinfo import ZoneInfo

EASTERN = ZoneInfo("America/New_York")
UTC = timezone.utc

EXPECTED_SCHEDULE_ROWS = 41_448
EXPECTED_VERIFIED = 2_727
EXPECTED_AMBIGUOUS_ROWS = 6
EXPECTED_ONE_HOUR = 14

ONE_HOUR_SECONDS = 3600.0
VERIFIED_METHODS = frozenset({"slug_date", "slug_previous_day", "slug_next_day", "game_start_eastern_date"})
_SLUG_DATE = re.compile(r"(\d{4}-\d{2}-\d{2})$")

# --- scheduled-time classification -------------------------------------------------

NULL = "null"
INVALID_NAIVE = "invalid_naive"
INVALID_UNPARSEABLE = "invalid_unparseable"
INVALID_TYPE = "invalid_type"
INVALID_GAME_DATE = "invalid_game_date"
OK = "ok"


def parse_scheduled_instant(value: Any) -> tuple[str, datetime | None]:
    """Return ``(kind, aware_datetime)``. Naive and unparseable values are invalid.

    A naive value is never assumed to be UTC or Eastern. Strings need an
    explicit offset or ``Z``.
    """

    if value is None:
        return NULL, None
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return NULL, None
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        text = re.sub(r"([+-]\d{2})$", r"\1:00", text)
        try:
            parsed = datetime.fromisoformat(text)
        except ValueError:
            return INVALID_UNPARSEABLE, None
    elif isinstance(value, datetime):
        parsed = value
    else:
        return INVALID_TYPE, None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return INVALID_NAIVE, None
    return OK, parsed


def parse_game_date(value: Any) -> date | None:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        try:
            return date.fromisoformat(value.strip())
        except ValueError:
            return None
    return None


def eastern_date(instant: datetime) -> date:
    """Calendar date in America/New_York. Handles EST and EDT. Never uses the UTC date."""

    return instant.astimezone(EASTERN).date()


def dst_transition_dates(first_year: int, last_year: int) -> list[dict[str, Any]]:
    """Dates in America/New_York where the UTC offset changes, read from zoneinfo."""

    found: list[dict[str, Any]] = []
    day = date(first_year, 1, 1)
    end = date(last_year, 12, 31)
    previous = datetime(day.year, day.month, day.day, 12, tzinfo=EASTERN).utcoffset()
    while day <= end:
        day += timedelta(days=1)
        offset = datetime(day.year, day.month, day.day, 12, tzinfo=EASTERN).utcoffset()
        if offset != previous:
            found.append({
                "date": day.isoformat(),
                "kind": "spring_forward" if offset > previous else "fall_back",
                "offset_before_hours": previous.total_seconds() / 3600,
                "offset_after_hours": offset.total_seconds() / 3600,
            })
            previous = offset
    return found


def check_schedule_row(key: Any, game_date: Any, start_time: Any) -> dict[str, Any]:
    """Compare one row. The inputs are not modified."""

    kind, instant = parse_scheduled_instant(start_time)
    expected = parse_game_date(game_date)
    result: dict[str, Any] = {
        "key": key,
        "game_date": None if expected is None else expected.isoformat(),
        "start_time_original": start_time if isinstance(start_time, str) else (None if start_time is None else str(start_time)),
        "status": kind,
        "eastern_date": None,
        "utc_date": None,
        "eastern_local": None,
        "utc_offset_hours": None,
        "utc_date_differs_from_eastern": None,
    }
    if expected is None:
        result["status"] = INVALID_GAME_DATE
        return result
    if instant is None:
        return result
    local = instant.astimezone(EASTERN)
    utc_date = instant.astimezone(UTC).date()
    result.update({
        "eastern_date": local.date().isoformat(),
        "utc_date": utc_date.isoformat(),
        "eastern_local": local.isoformat(),
        "utc_offset_hours": local.utcoffset().total_seconds() / 3600,
        "utc_date_differs_from_eastern": utc_date != local.date(),
        "status": "match" if local.date() == expected else "mismatch",
    })
    return result


def validate_schedule_rows(rows: Iterable[Mapping[str, Any]], *, expected_rows: int | None = EXPECTED_SCHEDULE_ROWS) -> dict[str, Any]:
    """Validate ``game_id``, ``game_date``, ``start_time`` rows. Returns counts and every mismatch."""

    counts: Counter[str] = Counter()
    mismatches: list[dict[str, Any]] = []
    invalid: list[dict[str, Any]] = []
    nulls: list[Any] = []
    checked: list[dict[str, Any]] = []
    offsets: Counter[str] = Counter()
    for row in rows:
        item = check_schedule_row(row.get("game_id"), row.get("game_date"), row.get("start_time"))
        counts["rows_checked"] += 1
        status = item["status"]
        if status == "match":
            counts["matches"] += 1
        elif status == "mismatch":
            counts["mismatches"] += 1
            mismatches.append(item)
        elif status == NULL:
            counts["nulls"] += 1
            nulls.append(item["key"])
        else:
            counts["invalid"] += 1
            invalid.append(item)
        if item["utc_date_differs_from_eastern"]:
            counts["utc_date_differs_from_eastern"] += 1
        if item["utc_offset_hours"] is not None:
            offsets["EST" if item["utc_offset_hours"] == -5 else "EDT" if item["utc_offset_hours"] == -4 else "other"] += 1
        checked.append(item)

    dates = [parse_game_date(item["game_date"]) for item in checked if item["game_date"]]
    transitions: list[dict[str, Any]] = []
    inside = near = 0
    if dates:
        first, last = min(dates), max(dates)
        for transition in dst_transition_dates(first.year, last.year):
            day = date.fromisoformat(transition["date"])
            on = [item for item in checked if item["game_date"] == day.isoformat()]
            around = [item for item in checked if item["game_date"] and abs((date.fromisoformat(item["game_date"]) - day).days) <= 1]
            hours = sorted(
                datetime.fromisoformat(item["eastern_local"]).hour * 60 + datetime.fromisoformat(item["eastern_local"]).minute
                for item in on if item["eastern_local"]
            )
            transitions.append({
                **transition,
                "games_on_date": len(on),
                "games_within_one_day": len(around),
                "mismatches_within_one_day": sum(1 for item in around if item["status"] == "mismatch"),
                "utc_date_differs_within_one_day": sum(1 for item in around if item["utc_date_differs_from_eastern"]),
                "eastern_local_range_on_date": None if not hours else f"{hours[0] // 60:02d}:{hours[0] % 60:02d}-{hours[-1] // 60:02d}:{hours[-1] % 60:02d}",
            })
            inside += len(on)
            near += len(around)
    summary = {
        "rows_checked": counts["rows_checked"],
        "expected_rows": expected_rows,
        "row_count_matches_expected": None if expected_rows is None else counts["rows_checked"] == expected_rows,
        "matches": counts["matches"],
        "mismatches": counts["mismatches"],
        "nulls": counts["nulls"],
        "invalid": counts["invalid"],
        "utc_date_differs_from_eastern": counts["utc_date_differs_from_eastern"],
        "offset_rows": dict(offsets),
        "rows_on_dst_transition_dates": inside,
        "rows_within_one_day_of_dst_transition": near,
        "dst_transitions_in_range": len(transitions),
        "passed": counts["mismatches"] == 0 and counts["nulls"] == 0 and counts["invalid"] == 0 and counts["rows_checked"] > 0,
    }
    return {
        "summary": summary,
        "dst_transitions": transitions,
        "mismatch_list": mismatches,
        "invalid_list": invalid,
        "null_keys": nulls,
        "game_date_range": None if not dates else [min(dates).isoformat(), max(dates).isoformat()],
    }


# --- reading the real schedule (read-only) ----------------------------------------------

def schedule_staging_files() -> list[Path]:
    from ingestion.nba.lake import STAGING

    return sorted((STAGING / "files" / "stats" / "schedule").glob("season=*/data.parquet"))


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _registered_schedule_files(cursor) -> dict[str, dict[str, Any]]:
    cursor.execute(
        """
        SELECT f.sha256, f.byte_size, f.row_count, f.relative_path, l.source_revision
        FROM raw.lake_files AS f
        JOIN raw.lake_datasets AS l ON l.dataset_id = f.dataset_id
        WHERE l.dataset_name = 'nba_schedule'
        """
    )
    return {row[0]: {"byte_size": row[1], "row_count": row[2], "relative_path": row[3], "source_revision": row[4]} for row in cursor.fetchall()}


def load_schedule_local() -> dict[str, Any]:
    """Read staged schedule Parquet. Files must match ``raw.lake_files`` by SHA-256."""

    import pyarrow.parquet as pq

    from query.research import _readonly_postgres

    files = schedule_staging_files()
    if not files:
        raise FileNotFoundError("No staged NBA schedule Parquet files were found.")
    connection = _readonly_postgres()
    try:
        with connection.cursor() as cursor:
            registered = _registered_schedule_files(cursor)
    finally:
        connection.close()
    rows: list[dict[str, Any]] = []
    unmatched: list[str] = []
    revisions: set[str] = set()
    types: set[str] = set()
    for path in files:
        digest = _sha256(path)
        meta = registered.get(digest)
        if meta is None or meta["byte_size"] != path.stat().st_size:
            unmatched.append(str(path))
            continue
        revisions.add(str(meta["source_revision"]))
        table = pq.ParquetFile(path).read(columns=["game_id", "game_date", "start_time"])
        types.add(str(table.schema.field("start_time").type))
        rows.extend(table.to_pylist())
    if unmatched:
        raise RuntimeError(f"Staged schedule files do not match raw.lake_files: {unmatched}")
    return {
        "source": "local_staging_parquet_sha256_verified",
        "files": len(files),
        "registered_files": len(registered),
        "source_revisions": sorted(revisions),
        "start_time_parquet_types": sorted(types),
        "rows": rows,
    }


def load_schedule_gcs() -> dict[str, Any]:
    """Read the pinned raw schedule from GCS through DuckDB. Read only."""

    from query import catalog
    from query.nba import load_pin, raw_glob

    pin = load_pin()
    revision = str(pin["source_revision"])
    import duckdb

    connection = duckdb.connect(database=":memory:")
    try:
        catalog.configure_gcs(connection)
        connection.execute("SET TimeZone = 'UTC'")
        glob = raw_glob("stats", "schedule", revision, True)
        quoted = catalog.sql_quote(glob)
        kind = connection.execute(
            f"SELECT typeof(start_time) FROM read_parquet({quoted}, hive_partitioning = true, hive_types = {{'season': 'INTEGER'}}) LIMIT 1"
        ).fetchone()
        result = connection.execute(
            f"SELECT game_id, game_date, start_time FROM read_parquet({quoted}, hive_partitioning = true, hive_types = {{'season': 'INTEGER'}})"
        )
        columns = [item[0] for item in result.description]
        rows = [dict(zip(columns, row)) for row in result.fetchall()]
    finally:
        connection.close()
    return {
        "source": "gcs_raw_parquet_read_only",
        "files": None,
        "registered_files": None,
        "source_revisions": [revision],
        "start_time_parquet_types": [kind[0]] if kind else [],
        "rows": rows,
    }


def load_schedule(source: str = "auto") -> dict[str, Any]:
    if source == "local":
        return load_schedule_local()
    if source == "gcs":
        return load_schedule_gcs()
    if source != "auto":
        raise ValueError("source must be auto, local, or gcs.")
    try:
        return load_schedule_local()
    except (FileNotFoundError, RuntimeError):
        return load_schedule_gcs()


def validate_schedule(source: str = "auto") -> dict[str, Any]:
    """Validate the real schedule. ``start_time`` and ``game_date`` are read, never altered."""

    loaded = load_schedule(source)
    rows = loaded.pop("rows")
    result = validate_schedule_rows(rows)
    result["data_source"] = loaded
    result["rules"] = [
        "start_time is read as a timezone-aware instant. Naive and unparseable values are invalid, not assumed.",
        "The instant is converted with zoneinfo America/New_York (EST and EDT) before comparing its date to game_date.",
        "The UTC calendar date is reported separately and is never substituted for the Eastern date.",
        "No value was modified. This is a read-only check of scheduled start, not actual tip-off.",
    ]
    return result


# --- crosswalk ---------------------------------------------------------------------------

@dataclass
class _Check:
    name: str
    passed: bool
    observed: Any
    expected: Any = None
    detail: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {"name": self.name, "passed": self.passed, "observed": self.observed, "expected": self.expected, "detail": self.detail}


_CROSSWALK_COLUMNS = """
crosswalk_id, audit_id, polymarket_event_id, polymarket_slug, polymarket_season_label,
polymarket_game_start_time_text, polymarket_game_start_time_utc, nba_game_id, nba_season_end_year,
nba_game_date, nba_scheduled_start_utc, nba_home_team_id, nba_away_team_id, nba_game_type,
match_method, start_time_delta_seconds, start_time_equal, match_status, validation_result,
notes, created_at
"""

_VERIFIED_REQUIRED = (
    "polymarket_event_id", "polymarket_slug", "polymarket_season_label", "polymarket_game_start_time_text",
    "polymarket_game_start_time_utc", "nba_game_id", "nba_season_end_year", "nba_game_date",
    "nba_scheduled_start_utc", "nba_home_team_id", "nba_away_team_id", "nba_game_type",
    "match_method", "start_time_delta_seconds", "start_time_equal", "match_status",
    "validation_result", "created_at",
)


def validate_crosswalk(
    audit_id: str | None = None,
    *,
    schedule_rows: Sequence[Mapping[str, Any]] | None = None,
    include_row_lists: bool = True,
) -> dict[str, Any]:
    """Validate the verified crosswalk cohort. Read-only. No crosswalk edits.

    ``schedule_rows`` (game_id, game_date, start_time from the schedule
    Parquet) adds a comparison against the schedule itself, independent of the
    copy stored in the crosswalk.
    """

    from ingestion.nba.spec import CROSSWALK_AUDIT_ID
    from query.research import _readonly_postgres

    audit = audit_id or CROSSWALK_AUDIT_ID
    connection = _readonly_postgres()
    try:
        with connection.cursor() as cursor:
            cursor.execute(f"SELECT {_CROSSWALK_COLUMNS} FROM raw.nba_game_crosswalk WHERE audit_id = %s", (audit,))
            names = [item[0] for item in cursor.description]
            rows = [dict(zip(names, row)) for row in cursor.fetchall()]
            cursor.execute("SELECT DISTINCT audit_id FROM raw.nba_game_crosswalk ORDER BY 1")
            audit_ids = [row[0] for row in cursor.fetchall()]
            cursor.execute(
                """
                SELECT table_name, column_name FROM information_schema.columns
                WHERE table_schema = 'raw' AND column_name = 'actual_start_time_utc'
                """
            )
            actual_columns = [f"{table}.{column}" for table, column in cursor.fetchall()]
            cursor.execute(
                """
                SELECT event_id, count(DISTINCT game_start_time_utc) AS distinct_starts,
                       min(game_start_time_utc) AS start_utc, min(game_start_time) AS start_text
                FROM raw.polymarket_nba_markets
                WHERE game_start_time_utc IS NOT NULL
                GROUP BY event_id
                """
            )
            market_starts = {row[0]: {"distinct": row[1], "utc": row[2], "text": row[3]} for row in cursor.fetchall()}
    finally:
        connection.close()

    by_status: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        by_status[row["match_status"]].append(row)
    verified = by_status.get("high_confidence", [])
    ambiguous = by_status.get("rejected_ambiguous", [])
    unresolved = by_status.get("candidate_unresolved", [])
    one_hour = [row for row in unresolved if row["start_time_delta_seconds"] is not None and abs(row["start_time_delta_seconds"]) == ONE_HOUR_SECONDS]

    checks: list[_Check] = []
    findings: list[dict[str, Any]] = []

    # Identity: one NBA game <-> one Polymarket event, both directions.
    event_counts = Counter(row["polymarket_event_id"] for row in verified)
    game_counts = Counter(row["nba_game_id"] for row in verified)
    duplicate_events = sorted(key for key, n in event_counts.items() if n > 1)
    duplicate_games = sorted(key for key, n in game_counts.items() if n > 1)
    verified_events, verified_games = set(event_counts), set(game_counts)
    outside_events = Counter(row["polymarket_event_id"] for row in rows if row["match_status"] != "high_confidence" and row["polymarket_event_id"] in verified_events)
    other_candidates = [
        {"nba_game_id": row["nba_game_id"], "polymarket_event_id": row["polymarket_event_id"], "polymarket_slug": row["polymarket_slug"],
         "match_status": row["match_status"], "match_method": row["match_method"], "start_time_delta_seconds": row["start_time_delta_seconds"]}
        for row in rows if row["match_status"] != "high_confidence" and row["nba_game_id"] in verified_games
    ]
    checks.append(_Check("verified_row_count", len(verified) == EXPECTED_VERIFIED, len(verified), EXPECTED_VERIFIED,
                         "Informational comparison with the number reported earlier."))
    checks.append(_Check("verified_one_to_one", not duplicate_events and not duplicate_games and len(verified_events) == len(verified) == len(verified_games),
                         {"rows": len(verified), "distinct_events": len(verified_events), "distinct_games": len(verified_games),
                          "duplicate_events": len(duplicate_events), "duplicate_games": len(duplicate_games)}, "rows == events == games"))
    checks.append(_Check("verified_events_not_reused_by_other_statuses", not outside_events, {"events_reused": len(outside_events)}, 0,
                         "A verified Polymarket event must not appear in any non-verified row."))
    findings.append({
        "name": "verified_games_with_other_unresolved_candidate_events",
        "count": len({item["nba_game_id"] for item in other_candidates}),
        "rows": other_candidates,
        "meaning": "A verified game also appears in non-verified rows paired with a different Polymarket event on an adjacent slug date. "
                   "Those rows are not time-equal, so the verified cohort stays one-to-one on its own rows. Reported, not changed.",
    })

    # Scheduled-time agreement, comparing tz-aware instants.
    unequal, bad_delta, bad_flag, naive = [], [], [], []
    for row in verified:
        a, b = row["nba_scheduled_start_utc"], row["polymarket_game_start_time_utc"]
        if a is None or b is None or a.tzinfo is None or b.tzinfo is None:
            naive.append(row["crosswalk_id"])
            continue
        if a != b:
            unequal.append(row["crosswalk_id"])
        if row["start_time_delta_seconds"] != (b - a).total_seconds() or row["start_time_delta_seconds"] != 0:
            bad_delta.append(row["crosswalk_id"])
        if row["start_time_equal"] is not True:
            bad_flag.append(row["crosswalk_id"])
    checks.append(_Check("verified_scheduled_instants_equal", not unequal and not naive and not bad_delta and not bad_flag,
                         {"unequal_instants": len(unequal), "missing_or_naive": len(naive), "delta_not_zero": len(bad_delta), "flag_not_true": len(bad_flag)}, 0,
                         "Instant comparison of nba_scheduled_start_utc and polymarket_game_start_time_utc. Not actual tip-off."))

    # Polymarket start against the markets table (independent of the crosswalk copy).
    market_diff, market_missing, market_text_diff = [], [], []
    for row in verified:
        market = market_starts.get(row["polymarket_event_id"])
        if market is None:
            market_missing.append(row["polymarket_event_id"])
        elif market["distinct"] != 1 or market["utc"] != row["polymarket_game_start_time_utc"]:
            market_diff.append(row["polymarket_event_id"])
        elif market["text"] != row["polymarket_game_start_time_text"]:
            market_text_diff.append(row["polymarket_event_id"])
    checks.append(_Check("polymarket_start_matches_markets_table", not market_diff and not market_missing and not market_text_diff,
                         {"differs": len(market_diff), "event_without_market_start": len(market_missing), "source_text_differs": len(market_text_diff)}, 0,
                         "Crosswalk copy compared with raw.polymarket_nba_markets for the same event."))

    if schedule_rows is not None:
        schedule = {str(item["game_id"]): item for item in schedule_rows}
        absent, schedule_diff, date_diff = [], [], []
        for row in verified:
            item = schedule.get(row["nba_game_id"])
            if item is None:
                absent.append(row["nba_game_id"])
                continue
            kind, instant = parse_scheduled_instant(item["start_time"])
            if kind != OK or instant != row["nba_scheduled_start_utc"]:
                schedule_diff.append(row["nba_game_id"])
            if parse_game_date(item["game_date"]) != row["nba_game_date"]:
                date_diff.append(row["nba_game_id"])
        checks.append(_Check("verified_start_matches_schedule_parquet", not absent and not schedule_diff and not date_diff,
                             {"game_not_in_schedule": len(absent), "start_time_differs": len(schedule_diff), "game_date_differs": len(date_diff)}, 0,
                             "Crosswalk copy compared with the schedule source rows."))

    # Eastern date of both scheduled instants against nba_game_date.
    nba_eastern_diff = [row["crosswalk_id"] for row in verified if row["nba_scheduled_start_utc"] and eastern_date(row["nba_scheduled_start_utc"]) != row["nba_game_date"]]
    pm_eastern_diff = [row["crosswalk_id"] for row in verified if row["polymarket_game_start_time_utc"] and eastern_date(row["polymarket_game_start_time_utc"]) != row["nba_game_date"]]
    utc_differs = sum(1 for row in verified if row["nba_scheduled_start_utc"] and row["nba_scheduled_start_utc"].astimezone(UTC).date() != row["nba_game_date"])
    checks.append(_Check("verified_eastern_date_equals_game_date", not nba_eastern_diff and not pm_eastern_diff,
                         {"nba_eastern_mismatch": len(nba_eastern_diff), "polymarket_eastern_mismatch": len(pm_eastern_diff), "utc_date_differs_from_game_date": utc_differs}, 0,
                         "The UTC-date count is informational and is never used as the NBA game date."))

    # Source identifiers and timestamps preserved/populated; method and confidence.
    missing: dict[str, int] = {}
    for column in _VERIFIED_REQUIRED:
        count = sum(1 for row in verified if row[column] is None or row[column] == "")
        if count:
            missing[column] = count
    checks.append(_Check("verified_required_fields_populated", not missing, missing, {}, "Original identifiers and timestamps, including the source start text."))
    methods = Counter(row["match_method"] for row in verified)
    bad_methods = {key: n for key, n in methods.items() if key not in VERIFIED_METHODS}
    not_pass = sum(1 for row in verified if row["validation_result"] != "pass")
    slug_issues: list[dict[str, Any]] = []
    for row in verified:
        match = _SLUG_DATE.search(row["polymarket_slug"] or "")
        if not match:
            slug_issues.append({"crosswalk_id": row["crosswalk_id"], "problem": "slug has no trailing date"})
            continue
        slug_date = date.fromisoformat(match.group(1))
        offset = {"slug_date": 0, "slug_previous_day": -1, "slug_next_day": 1}.get(row["match_method"])
        if offset is not None and slug_date != row["nba_game_date"] - timedelta(days=offset):
            slug_issues.append({"crosswalk_id": row["crosswalk_id"], "method": row["match_method"], "slug": row["polymarket_slug"], "game_date": row["nba_game_date"].isoformat()})
    checks.append(_Check("verified_method_and_confidence_consistent", not bad_methods and not not_pass and not slug_issues,
                         {"methods": dict(methods), "unapproved_methods": bad_methods, "validation_result_not_pass": not_pass, "slug_date_inconsistent": len(slug_issues)},
                         "methods in " + ",".join(sorted(VERIFIED_METHODS)),
                         "match_method and slug date agree with nba_game_date; match_status is high_confidence only for pair-slug or Eastern-date methods."))
    games_per_event_distinct_dates = sum(1 for row in verified if row["created_at"] is None)
    checks.append(_Check("verified_created_at_present", games_per_event_distinct_dates == 0, games_per_event_distinct_dates, 0))

    # Audit revision.
    checks.append(_Check("audit_id_consistent", audit == CROSSWALK_AUDIT_ID and bool(rows) and audit in audit_ids,
                         {"requested": audit, "research_layer_default": CROSSWALK_AUDIT_ID, "audit_ids_in_table": audit_ids, "rows_for_audit": len(rows)}, CROSSWALK_AUDIT_ID,
                         "Every verified row carries the audit id the research layer filters on."))
    checks.append(_Check("no_actual_start_time_column", not actual_columns, actual_columns, [],
                         "actual_start_time_utc must stay absent. It is not manufactured from start_time."))

    # Cohorts that must stay outside.
    ambiguous_events = {row["polymarket_event_id"] for row in ambiguous}
    ambiguous_games = {row["nba_game_id"] for row in ambiguous}
    checks.append(_Check("ambiguous_excluded", len(ambiguous) == EXPECTED_AMBIGUOUS_ROWS and not (ambiguous_events & verified_events) and not (ambiguous_games & verified_games),
                         {"rows": len(ambiguous), "events": len(ambiguous_events), "games": len(ambiguous_games),
                          "in_verified": len((ambiguous_events & verified_events) | (ambiguous_games & verified_games)),
                          "scheduled_starts_equal": sum(1 for row in ambiguous if row["start_time_equal"])},
                         {"rows": EXPECTED_AMBIGUOUS_ROWS}, "Identity is ambiguous even though scheduled starts agree. They stay out of the verified cohort."))
    one_hour_ids = {row["crosswalk_id"] for row in one_hour}
    checks.append(_Check("one_hour_discrepancies_unresolved", len(one_hour) == EXPECTED_ONE_HOUR and not (one_hour_ids & {row["crosswalk_id"] for row in verified})
                         and all(row["match_status"] == "candidate_unresolved" and row["start_time_equal"] is False for row in one_hour),
                         {"rows": len(one_hour), "statuses": dict(Counter(row["match_status"] for row in one_hour)),
                          "delta_seconds": dict(Counter(row["start_time_delta_seconds"] for row in one_hour)),
                          "by_month": dict(sorted(Counter(row["nba_game_date"].strftime("%Y-%m") for row in one_hour).items()))},
                         {"rows": EXPECTED_ONE_HOUR, "status": "candidate_unresolved"}, "Not promoted. No crosswalk edit."))

    summary = {
        "audit_id": audit,
        "status_counts": {key: len(value) for key, value in sorted(by_status.items())},
        "verified_rows": len(verified),
        "expected_verified_rows": EXPECTED_VERIFIED,
        "ambiguous_rows": len(ambiguous),
        "one_hour_discrepancy_rows": len(one_hour),
        "checks_passed": sum(1 for check in checks if check.passed),
        "checks_total": len(checks),
        "passed": all(check.passed for check in checks),
        "concepts": {
            "identity_confidence": "match_status and the one-to-one structure of the cohort",
            "scheduled_time_agreement": "instant equality of two scheduled starts (start_time_equal, delta 0)",
            "actual_tipoff": "not available; actual_start_time_utc is not a column and is not inferred",
        },
    }
    result: dict[str, Any] = {"summary": summary, "checks": [check.to_dict() for check in checks], "findings": findings}
    if include_row_lists:
        result["ambiguous_events"] = [
            {key: (value.isoformat() if hasattr(value, "isoformat") else value) for key, value in row.items() if key in {"crosswalk_id", "polymarket_event_id", "polymarket_slug", "nba_game_id", "nba_game_date", "start_time_equal", "start_time_delta_seconds"}}
            for row in ambiguous
        ]
        result["one_hour_discrepancies"] = [
            {key: (value.isoformat() if hasattr(value, "isoformat") else value) for key, value in row.items() if key in {"crosswalk_id", "polymarket_event_id", "polymarket_slug", "nba_game_id", "nba_game_date", "match_method", "start_time_delta_seconds", "nba_scheduled_start_utc", "polymarket_game_start_time_utc"}}
            for row in one_hour
        ]
        result["slug_date_inconsistent"] = slug_issues
    return result


# --- command line ----------------------------------------------------------------------------

def _json_default(value: Any) -> Any:
    if hasattr(value, "isoformat"):
        return value.isoformat()
    return str(value)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Read-only NBA schedule and crosswalk validation.")
    parser.add_argument("target", choices=["schedule", "crosswalk", "all"])
    parser.add_argument("--source", default="auto", choices=["auto", "local", "gcs"])
    parser.add_argument("--output", help="Write the JSON results to this new file path.")
    args = parser.parse_args(argv)
    output: dict[str, Any] = {"generated_at": datetime.now(UTC).isoformat(), "read_only": True}
    schedule_rows = None
    if args.target in {"schedule", "all"}:
        loaded = load_schedule(args.source)
        schedule_rows = loaded.pop("rows")
        schedule = validate_schedule_rows(schedule_rows)
        schedule["data_source"] = loaded
        output["schedule"] = schedule
    if args.target in {"crosswalk", "all"}:
        output["crosswalk"] = validate_crosswalk(schedule_rows=schedule_rows)
    text = json.dumps(output, indent=2, default=_json_default, sort_keys=False)
    if args.output:
        path = Path(args.output)
        if path.exists():
            parser.error(f"{path} already exists. Existing audit files are not overwritten.")
        path.write_text(text + "\n", encoding="utf-8")
    else:
        print(text)
    passed = all(output[key]["summary"]["passed"] for key in ("schedule", "crosswalk") if key in output)
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
