"""Read-only investigation of crosswalk exceptions. Edits nothing.

Two groups are examined, each game by game:

* verified NBA games that also appear in a ``candidate_unresolved`` row paired
  with a different Polymarket event (the "reused games"), and
* ``candidate_unresolved`` rows whose scheduled starts differ by exactly one
  hour.

Evidence comes from the crosswalk, the staged schedule Parquet, and the
Polymarket event/market tables. Nothing is written to PostgreSQL, GCS, Parquet,
or the crosswalk, and no row changes status. The results of the one external
cross-check (public tip times and league announcements, collected by hand on
2026-12-13) are kept in ``EXTERNAL_EVIDENCE`` with their sources. They are
context for a human reviewer. They never promote a row.

Run from ``tradelab-ai``::

    python3 -m query.crosswalk_exceptions --output ../docs/data_sources/nba_crosswalk_exceptions.json
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from collections import Counter
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Sequence
from zoneinfo import ZoneInfo

from query.validation import EASTERN, dst_transition_dates, schedule_staging_files

ONE_HOUR = 3600.0
_ET_TIME = re.compile(r"scheduled for [A-Za-z]+ \d{1,2} at (\d{1,2}):(\d{2})\s*([AP]M) ET", re.IGNORECASE)

# Collected manually from public pages on 2026-12-13. Not machine verified.
EXTERNAL_EVIDENCE: dict[str, dict[str, Any]] = {
    "0022500369": {
        "finding": "Game moved from 2025-12-17 to 2025-12-18 after the NBA Cup knockout round. The 2025-12-17 Polymarket event is a stale predecessor for the same game.",
        "sources": ["https://www.ksat.com/news/local/2025/12/11/spurs-adjust-schedule-after-advancing-to-emirates-nba-cup-semifinals/", "https://www.nba.com/game/lac-vs-okc-0022500369"],
    },
    "0022500370": {
        "finding": "Spurs-Wizards was moved from 2025-12-17 to 2025-12-18 (8 PM ET). The 2025-12-17 event is a stale predecessor for the same game.",
        "sources": ["https://www.ksat.com/news/local/2025/12/11/spurs-adjust-schedule-after-advancing-to-emirates-nba-cup-semifinals/", "https://www.nba.com/game/was-vs-sas-0022500370"],
    },
    "0022500644": {
        "finding": "Warriors at Timberwolves was postponed on 2026-01-24 and played 2026-01-25 at 5:30 PM ET. The 2026-01-24 event is the pre-postponement event for the same game and carries real volume.",
        "sources": ["https://www.nba.com/news/warriors-timberwolves-game-postponed", "https://www.nba.com/game/gsw-vs-min-0022500644"],
    },
    "0022500529": {
        "finding": "The 2026-01-30 Bulls-Heat event is for Chicago at Miami, which the NBA moved from 2026-01-30 to 2026-01-31 (game 0022500692, already verified to event 187855). Game 0022500529 is Miami at Chicago on 2026-01-29. The candidate row pairs the event with the wrong game.",
        "sources": ["https://pr.nba.com/heat-bulls-schedule-adjustments/", "https://www.nba.com/game/mia-vs-chi-0022500529", "https://www.nba.com/game/chi-vs-mia-0022500692"],
    },
    "0022400441": {
        "finding": "Public sources give an 8:00 PM ET tip for Spurs at Timberwolves on 2024-12-29. Polymarket agrees. The schedule Parquet says 9:00 PM ET, one hour late.",
        "direction": "schedule_late",
        "sources": ["https://www.cbssports.com/nba/news/how-to-watch-minnesota-timberwolves-vs-san-antonio-spurs-tv-channel-nba-live-stream-info-start-time-29448132/", "https://www.targetcenter.com/events/detail/minnesota-timberwolves-v-san-antonio-spurs-2024"],
    },
    "0022400521": {
        "finding": "Originally 8:30 PM ET, moved up to 7:30 PM ET on the day for weather. The schedule Parquet carries the revised time. Polymarket kept the original.",
        "direction": "schedule_reflects_revision",
        "sources": ["https://www.si.com/nba/mavericks/news/nba-updates-start-time-dallas-mavericks-portland-trail-blazers-due-inclement-weather-0125", "https://www.nba.com/game/por-vs-dal-0022400521"],
    },
    "0022400586": {
        "finding": "Public sources give a 4:00 PM ET tip. The schedule Parquet agrees. Polymarket published 5:00 PM ET.",
        "direction": "polymarket_late",
        "sources": ["https://www.cbssports.com/nba/news/detroit-pistons-vs-phoenix-suns-how-to-watch-nba-online-tv-channel-live-stream-info-start-time-29446863/"],
    },
    "0022400624": {
        "finding": "Originally 7:30 PM ET, delayed to 8:30 PM ET on the day. The schedule Parquet carries the revised time. Polymarket kept the original.",
        "direction": "schedule_reflects_revision",
        "sources": ["https://www.nba.com/news/bucks-heat-game-delayed-an-hour-due-to-travel", "https://www.nba.com/game/mia-vs-mil-0022400624"],
    },
    "0022500092": {
        "finding": "Public sources give a 6:30 PM ET tip. The schedule Parquet agrees. Polymarket published 7:30 PM ET.",
        "direction": "polymarket_late",
        "sources": ["https://www.nba.com/game/mil-vs-tor-0022500092"],
    },
    "0022500841": {
        "finding": "Public sources give a 10:00 PM ET tip. The schedule Parquet agrees. Polymarket published 11:00 PM ET.",
        "direction": "polymarket_late",
        "sources": ["https://www.nba.com/game/min-vs-por-0022500841"],
    },
}
_NOV_1_2025 = {
    "finding": (
        "All six games on 2025-11-01 (the day before the fall-back transition) are one hour later in Polymarket than in the schedule "
        "Parquet. Public listings give 5, 6, 7, 7, 8, and 10 PM ET, which match the schedule Parquet. Polymarket published 6, 7, 8, 8, 9, and 11 PM ET."
    ),
    "direction": "polymarket_late",
    "sources": ["https://www.fanduel.com/research/nba-predictions-odds-11-1-2025", "https://rotogrinders.com/articles/nba-dfs-first-look-basketball-odds-salaries-stats-saturday-november-1-4159972"],
}
for _game in ("0022500142", "0022500143", "0022500144", "0022500145", "0022500146", "0022500147"):
    EXTERNAL_EVIDENCE[_game] = _NOV_1_2025


def description_et_time(description: str | None) -> str | None:
    """Time stated in the Polymarket event text ("scheduled for X at 8:00PM ET") as HH:MM, 24 hour."""

    if not description:
        return None
    match = _ET_TIME.search(description)
    if not match:
        return None
    hour = int(match.group(1)) % 12 + (12 if match.group(3).upper() == "PM" else 0)
    return f"{hour:02d}:{match.group(2)}"


def _iso(value: Any) -> str | None:
    return None if value is None else value.isoformat()


def _eastern(value: datetime) -> dict[str, str]:
    local = value.astimezone(EASTERN)
    return {"local": local.strftime("%Y-%m-%d %H:%M"), "zone": local.tzname() or "", "date": local.date().isoformat()}


def classify_one_hour(row: dict[str, Any], transitions: Sequence[date]) -> dict[str, Any]:
    """Facts about one one-hour row. No row is promoted."""

    nba = row["nba_scheduled_start_utc"]
    poly = row["polymarket_game_start_time_utc"]
    nba_et, poly_et = _eastern(nba), _eastern(poly)
    played = date.fromisoformat(nba_et["date"])
    nearest = min(abs((played - t).days) for t in transitions) if transitions else None
    stated = description_et_time(row.get("description"))
    poly_local = poly.astimezone(EASTERN).strftime("%H:%M")
    return {
        "delta_seconds_polymarket_minus_nba": float(row["start_time_delta_seconds"]),
        "nba_start_eastern": nba_et,
        "polymarket_start_eastern": poly_et,
        "same_eastern_date": nba_et["date"] == poly_et["date"],
        "same_eastern_date_as_game_date": nba_et["date"] == row["nba_game_date"].isoformat(),
        "utc_dates_differ_from_eastern": nba.date().isoformat() != nba_et["date"],
        "same_utc_offset_both_sides": nba.astimezone(EASTERN).utcoffset() == poly.astimezone(EASTERN).utcoffset(),
        "days_to_nearest_dst_transition": nearest,
        "polymarket_text_states_et_time": stated,
        "polymarket_text_matches_its_own_start": stated == poly_local if stated else None,
    }


def _load_schedule() -> dict[str, dict[str, Any]]:
    import pyarrow.parquet as pq

    out: dict[str, dict[str, Any]] = {}
    for path in schedule_staging_files():
        for item in pq.ParquetFile(path).read(columns=["game_id", "game_date", "start_time", "home_team_id", "away_team_id", "status"]).to_pylist():
            out[item["game_id"]] = item
    return out


def investigate(audit_id: str | None = None) -> dict[str, Any]:
    from ingestion.nba.spec import CROSSWALK_AUDIT_ID
    from psycopg2.extras import RealDictCursor
    from query.research import _readonly_postgres

    audit = audit_id or CROSSWALK_AUDIT_ID
    schedule = _load_schedule()
    connection = _readonly_postgres()
    try:
        with connection.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                """
                SELECT w.*, e.title, e.slug AS event_slug, e.start_date AS event_start_date, e.end_date AS event_end_date,
                       e.volume AS event_volume, e.n_markets, e.description
                FROM raw.nba_game_crosswalk w
                LEFT JOIN raw.polymarket_nba_events e ON e.event_id = w.polymarket_event_id
                WHERE w.audit_id = %s
                """,
                (audit,),
            )
            rows = [dict(r) for r in cur.fetchall()]
            cur.execute(
                """
                SELECT event_id, winner, resolution_status, volume
                FROM raw.polymarket_nba_markets WHERE market_type = 'moneyline'
                """
            )
            moneyline = {r["event_id"]: dict(r) for r in cur.fetchall()}
    finally:
        connection.close()

    verified = [r for r in rows if r["match_status"] == "high_confidence"]
    verified_games = {r["nba_game_id"] for r in verified}
    verified_events = {r["polymarket_event_id"] for r in verified}
    verified_by_game = {r["nba_game_id"]: r for r in verified}

    reused = []
    for r in sorted(rows, key=lambda x: (x["nba_game_id"] or "", x["crosswalk_id"])):
        if r["match_status"] == "high_confidence" or r["nba_game_id"] not in verified_games:
            continue
        v = verified_by_game[r["nba_game_id"]]
        game = schedule.get(r["nba_game_id"])
        mline_u, mline_v = moneyline.get(r["polymarket_event_id"], {}), moneyline.get(v["polymarket_event_id"], {})
        reused.append({
            "nba_game_id": r["nba_game_id"],
            "nba_game_date": r["nba_game_date"].isoformat(),
            "nba_scheduled_start_utc": _iso(r["nba_scheduled_start_utc"]),
            "schedule_status": game["status"] if game else None,
            "verified_row": {
                "crosswalk_id": v["crosswalk_id"], "polymarket_event_id": v["polymarket_event_id"], "slug": v["polymarket_slug"],
                "polymarket_start_utc": _iso(v["polymarket_game_start_time_utc"]), "match_method": v["match_method"],
                "delta_seconds": v["start_time_delta_seconds"], "n_markets": v["n_markets"], "event_volume": v["event_volume"],
                "moneyline_winner": mline_v.get("winner"),
            },
            "unresolved_row": {
                "crosswalk_id": r["crosswalk_id"], "match_status": r["match_status"], "polymarket_event_id": r["polymarket_event_id"],
                "slug": r["polymarket_slug"], "polymarket_start_utc": _iso(r["polymarket_game_start_time_utc"]),
                "match_method": r["match_method"], "delta_seconds": r["start_time_delta_seconds"], "n_markets": r["n_markets"],
                "event_volume": r["event_volume"], "event_created": r["event_start_date"], "moneyline_winner": mline_u.get("winner"),
                "event_also_verified_elsewhere": r["polymarket_event_id"] in verified_events,
                "event_title": r["title"],
            },
            "winners_agree": bool(mline_u.get("winner")) and mline_u.get("winner") == mline_v.get("winner"),
            "external_evidence": EXTERNAL_EVIDENCE.get(r["nba_game_id"]),
        })

    first_year = min(r["nba_game_date"].year for r in rows if r["nba_game_date"])
    last_year = max(r["nba_game_date"].year for r in rows if r["nba_game_date"])
    transitions = [date.fromisoformat(t["date"]) for t in dst_transition_dates(first_year, last_year)]
    one_hour = []
    for r in sorted(rows, key=lambda x: (x["nba_game_date"] or date.min, x["nba_game_id"] or "")):
        if r["match_status"] != "candidate_unresolved" or r["start_time_delta_seconds"] is None or abs(r["start_time_delta_seconds"]) != ONE_HOUR:
            continue
        same_day_verified = sum(1 for v in verified if v["nba_game_date"] == r["nba_game_date"])
        one_hour.append({
            "crosswalk_id": r["crosswalk_id"], "nba_game_id": r["nba_game_id"], "nba_game_date": r["nba_game_date"].isoformat(),
            "polymarket_event_id": r["polymarket_event_id"], "slug": r["polymarket_slug"], "match_method": r["match_method"],
            "n_markets": r["n_markets"], "event_volume": r["event_volume"],
            "verified_games_same_date_all_equal": same_day_verified,
            **classify_one_hour({**r}, transitions),
            "external_evidence": EXTERNAL_EVIDENCE.get(r["nba_game_id"]),
        })
    cause = Counter(item["external_evidence"]["direction"] if item["external_evidence"] else "not_checked" for item in one_hour)
    still_unresolved = [i for i in one_hour if i["external_evidence"] is None]
    verified_clean = (
        len(verified) == 2727
        and len({r["nba_game_id"] for r in verified}) == len(verified)
        and len(verified_events) == len(verified)
        and all(r["start_time_equal"] and r["start_time_delta_seconds"] == 0 for r in verified)
    )
    return {
        "audit_id": audit,
        "verified_cohort": {
            "rows": len(verified), "unique_games": len(verified_games), "unique_events": len(verified_events),
            "all_scheduled_starts_equal_delta_zero": all(r["start_time_equal"] and r["start_time_delta_seconds"] == 0 for r in verified),
            "one_to_one_and_unchanged": verified_clean,
        },
        "reused_games": reused,
        "one_hour_rows": one_hour,
        "summary": {
            "reused_game_count": len({item["nba_game_id"] for item in reused}),
            "reused_games_where_unresolved_event_resolves_same_winner": sum(1 for i in reused if i["winners_agree"]),
            "one_hour_rows": len(one_hour),
            "one_hour_plus": sum(1 for i in one_hour if i["delta_seconds_polymarket_minus_nba"] > 0),
            "one_hour_minus": sum(1 for i in one_hour if i["delta_seconds_polymarket_minus_nba"] < 0),
            "one_hour_direction_by_external_check": dict(cause),
            "one_hour_same_eastern_date_both_sides": sum(1 for i in one_hour if i["same_eastern_date"]),
            "one_hour_within_one_day_of_dst_transition": sum(1 for i in one_hour if i["days_to_nearest_dst_transition"] is not None and i["days_to_nearest_dst_transition"] <= 1),
            "one_hour_without_any_external_check": [i["nba_game_id"] for i in still_unresolved],
            "verified_cohort_affected": False if verified_clean else "check verified_cohort",
        },
    }


def _json_default(value: Any) -> Any:
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    return str(value)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", help="New JSON file. An existing file is never overwritten.")
    args = parser.parse_args(argv)
    result = investigate()
    text = json.dumps(result, indent=2, default=_json_default)
    if args.output:
        path = Path(args.output)
        if path.exists():
            print(f"Refusing to overwrite {path}", file=sys.stderr)
            return 2
        path.write_text(text + "\n", encoding="utf-8")
    else:
        print(text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
