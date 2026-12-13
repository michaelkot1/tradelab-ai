"""NBA schedule to Polymarket event crosswalk.

Set A (pair-slug matches inside the price window) and set B (pair-slug matches
with equal scheduled starts, not limited to the window) are counted separately.
High confidence requires one-to-one pair-slug identity and equal timestamps.
Ambiguous games stay unresolved. Equal scheduled starts are not actual tip times.
"""

from __future__ import annotations

import re
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from typing import Any
from zoneinfo import ZoneInfo

from ingestion.nba.spec import CROSSWALK_AUDIT_ID, HIGH_CONFIDENCE_EXPECTED, PRICE_WINDOW_END, PRICE_WINDOW_START

PAIR_SLUG = re.compile(r"^nba-([a-z0-9]+)-([a-z0-9]+)-(\d{4}-\d{2}-\d{2})$")
ABBREV_ALIASES = {"PHO": "PHX", "WSH": "WAS"}
PAIR_METHODS = frozenset({
    "slug_date",
    "slug_previous_day",
    "slug_next_day",
    "game_start_eastern_date",
})
EASTERN = ZoneInfo("America/New_York")
PLAY_IN_START = date(2024, 4, 16)
PLAY_IN_END = date(2024, 4, 19)
CUP_FINAL_GAME_ID = "0062400001"


def _as_utc(value: Any) -> datetime | None:
    if value is None or not isinstance(value, datetime):
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _as_date(value: Any) -> date | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    return date.fromisoformat(str(value)[:10])


def _eastern_date(value: datetime | None) -> date | None:
    if value is None:
        return None
    if value.tzinfo is None:
        return None
    return value.astimezone(EASTERN).date()


def _normalize_code(code: str) -> str:
    upper = code.upper()
    return ABBREV_ALIASES.get(upper, upper)


def nickname_index(teams: list[dict[str, Any]]) -> dict[str, str]:
    """Map a lowercase nickname to one abbreviation. Ambiguous nicknames are omitted."""

    owners: dict[str, set[str]] = defaultdict(set)
    for team in teams:
        abbrev = team.get("nba_abbrev")
        full_name = team.get("full_name")
        if not abbrev or not full_name:
            continue
        words = full_name.lower().split()
        keys = {" ".join(words), words[-1]}
        if len(words) >= 2:
            keys.add(" ".join(words[-2:]))
        for key in keys:
            owners[key].add(abbrev)
    return {key: next(iter(abbrevs)) for key, abbrevs in owners.items() if len(abbrevs) == 1}


def _index_schedule(schedule: list[dict[str, Any]], abbrev_by_team: dict[tuple[int, str], str]) -> dict[tuple[date, frozenset[str]], list[dict[str, Any]]]:
    index: dict[tuple[date, frozenset[str]], list[dict[str, Any]]] = defaultdict(list)
    for game in schedule:
        game_date = _as_date(game.get("game_date"))
        season = game.get("season")
        home = game.get("home_team_id")
        away = game.get("away_team_id")
        if game_date is None or season is None or not home or not away:
            continue
        home_abbrev = abbrev_by_team.get((int(season), str(home)))
        away_abbrev = abbrev_by_team.get((int(season), str(away)))
        if not home_abbrev or not away_abbrev:
            continue
        game = dict(game)
        game["home_abbrev"] = home_abbrev
        game["away_abbrev"] = away_abbrev
        index[(game_date, frozenset({home_abbrev, away_abbrev}))].append(game)
    return index


def _lookup(index: dict[tuple[date, frozenset[str]], list[dict[str, Any]]], day: date | None, pair: frozenset[str]) -> list[dict[str, Any]]:
    if day is None:
        return []
    return list(index.get((day, pair), []))


def _pair_candidates(
    index: dict[tuple[date, frozenset[str]], list[dict[str, Any]]],
    slug_day: date,
    pair: frozenset[str],
    game_start: datetime | None,
) -> tuple[str, list[dict[str, Any]]]:
    attempts = (
        ("slug_date", slug_day),
        ("slug_previous_day", slug_day - timedelta(days=1)),
        ("slug_next_day", slug_day + timedelta(days=1)),
        ("game_start_eastern_date", _eastern_date(game_start)),
    )
    for method, day in attempts:
        found = _lookup(index, day, pair)
        if found:
            return method, found
    return "unmatched", []


def _base_row(event: dict[str, Any], game: dict[str, Any] | None, method: str, status: str, notes: str) -> dict[str, Any]:
    return {
        "audit_id": CROSSWALK_AUDIT_ID,
        "polymarket_event_id": event.get("event_id"),
        "polymarket_slug": event.get("slug"),
        "polymarket_season_label": event.get("season"),
        "polymarket_game_start_time_text": event.get("game_start_time"),
        "polymarket_game_start_time_utc": _as_utc(event.get("game_start_time_utc")),
        "nba_game_id": None if game is None else str(game["game_id"]),
        "nba_season_end_year": None if game is None else int(game["season"]),
        "nba_game_date": None if game is None else _as_date(game.get("game_date")),
        "nba_scheduled_start_utc": None if game is None else _as_utc(game.get("start_time")),
        "nba_home_team_id": None if game is None else game.get("home_team_id"),
        "nba_away_team_id": None if game is None else game.get("away_team_id"),
        "nba_game_type": None if game is None else game.get("game_type"),
        "match_method": method,
        "match_status": status,
        "notes": notes,
        "price_window_start": date.fromisoformat(PRICE_WINDOW_START),
        "price_window_end": date.fromisoformat(PRICE_WINDOW_END),
    }


def _status_for_pair(method: str, games: list[dict[str, Any]], event: dict[str, Any]) -> str:
    if len(games) != 1:
        return "rejected_ambiguous"
    game = games[0]
    start = game.get("start_time")
    market_start = event.get("game_start_time_utc")
    if method not in PAIR_METHODS:
        return "candidate_unresolved"
    if _as_utc(start) is None or _as_utc(market_start) is None or _as_utc(start) != _as_utc(market_start):
        return "candidate_unresolved"
    return "high_confidence"


def _demote_conflicts(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """One high-confidence event and one high-confidence game. Conflicts stay unresolved."""

    by_event: dict[str, list[dict[str, Any]]] = defaultdict(list)
    by_game: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        if row["match_status"] != "high_confidence":
            continue
        by_event[row["polymarket_event_id"]].append(row)
        by_game[row["nba_game_id"]].append(row)
    conflicted: set[int] = set()
    for group in list(by_event.values()) + list(by_game.values()):
        if len(group) > 1:
            conflicted.update(id(item) for item in group)
    demoted = []
    for row in rows:
        if id(row) in conflicted:
            row = dict(row)
            row["match_status"] = "rejected_ambiguous"
            row["notes"] = (row["notes"] + " Held out of high confidence because the event or game is not one-to-one.").strip()
        demoted.append(row)
    return demoted


def build_crosswalk(
    schedule: list[dict[str, Any]],
    teams: list[dict[str, Any]],
    events: list[dict[str, Any]],
    moneyline_outcomes: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    abbrev_by_team = {
        (int(team["season"]), str(team["team_id"])): team["nba_abbrev"]
        for team in teams
        if team.get("season") is not None and team.get("team_id") and team.get("nba_abbrev")
    }
    index = _index_schedule(schedule, abbrev_by_team)
    nicknames = nickname_index(teams)
    outcomes_by_event: dict[str, list[list[str]]] = defaultdict(list)
    for market in moneyline_outcomes:
        outcomes = market.get("outcomes") or []
        if len(outcomes) >= 2:
            outcomes_by_event[market["event_id"]].append([str(item) for item in outcomes])

    rows: list[dict[str, Any]] = []
    pair_events = []
    for event in events:
        slug = event.get("slug") or ""
        matched = PAIR_SLUG.match(slug)
        if event.get("is_game") and matched:
            pair_events.append((event, matched))

    for event, matched in pair_events:
        away = _normalize_code(matched.group(1))
        home = _normalize_code(matched.group(2))
        slug_day = date.fromisoformat(matched.group(3))
        pair = frozenset({away, home})
        method, games = _pair_candidates(index, slug_day, pair, event.get("game_start_time_utc"))
        if method == "unmatched":
            rows.append(_base_row(
                event, None, "unmatched", "unmatched_polymarket",
                "Pair slug did not match a schedule game on the slug date, the adjacent dates, or the Eastern date of game_start_time_utc.",
            ))
            continue
        status = _status_for_pair(method, games, event)
        if status == "rejected_ambiguous":
            for game in games:
                rows.append(_base_row(event, game, method, status, "More than one schedule game matched this team pair and date."))
            continue
        rows.append(_base_row(event, games[0], method, status, "Pair-slug match. Equal scheduled starts are not actual tip timestamps."))

    for event in events:
        slug = event.get("slug") or ""
        if PAIR_SLUG.match(slug):
            continue
        title = (event.get("title") or "")
        if "nba cup final" in title.lower():
            cup = next((game for game in schedule if str(game.get("game_id")) == CUP_FINAL_GAME_ID), None)
            rows.append(_base_row(
                event,
                cup,
                "cup_final_manual",
                "candidate_unresolved",
                "Manual cup final. Clocks may match, and the row stays unresolved so the high-confidence count is not 2734.",
            ))
            continue
        if event.get("is_game"):
            for outcome_pair in outcomes_by_event.get(event["event_id"], []):
                abbrevs = []
                for outcome in outcome_pair:
                    abbrev = nicknames.get(outcome.lower())
                    if abbrev:
                        abbrevs.append(abbrev)
                if len(set(abbrevs)) != 2:
                    continue
                day = _eastern_date(event.get("game_start_time_utc"))
                found = _lookup(index, day, frozenset(abbrevs))
                if len(found) == 1:
                    rows.append(_base_row(
                        event, found[0], "nickname_moneyline", "candidate_unresolved",
                        "Non-pair event. Not high confidence because the event is not a one-game pair slug.",
                    ))
            continue
        if event.get("game_start_time_utc") is None:
            for outcome_pair in outcomes_by_event.get(event["event_id"], []):
                abbrevs = [nicknames.get(outcome.lower()) for outcome in outcome_pair]
                abbrevs = [item for item in abbrevs if item]
                if len(set(abbrevs)) != 2:
                    continue
                found = []
                day = PLAY_IN_START
                while day <= PLAY_IN_END:
                    found.extend(_lookup(index, day, frozenset(abbrevs)))
                    day += timedelta(days=1)
                unique = {str(game["game_id"]): game for game in found}
                if len(unique) == 1:
                    rows.append(_base_row(
                        next(iter(unique.values())) and event,
                        next(iter(unique.values())),
                        "play_in_bounded_window",
                        "candidate_unresolved",
                        "2024 play-in moneyline with a null Polymarket tip. Not high confidence.",
                    ))

    rows = _dedupe(rows)
    rows = _demote_conflicts(rows)
    matched_game_ids = {row["nba_game_id"] for row in rows if row.get("nba_game_id")}
    for game in _franchise_window_games(schedule, teams):
        if str(game["game_id"]) not in matched_game_ids:
            rows.append(_base_row(
                {"event_id": None, "slug": None},
                game,
                "unmatched",
                "unmatched_nba",
                "Franchise schedule game inside the price window with no Polymarket game match.",
            ))
    summary = reconcile(rows)
    summary["high_confidence_expected"] = HIGH_CONFIDENCE_EXPECTED
    summary["set_a_expected"] = 2733
    summary["set_b_expected"] = 2733
    summary["high_confidence_matches_expected"] = summary["high_confidence"] == HIGH_CONFIDENCE_EXPECTED
    summary["sets_are_not_the_same_events"] = (
        summary.get("only_a", 0) > 0 or summary.get("only_b", 0) > 0
    )
    return rows, summary


def _dedupe(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    seen: set[tuple[Any, ...]] = set()
    kept = []
    for row in rows:
        key = (row.get("polymarket_event_id"), row.get("nba_game_id"), row.get("match_method"), row.get("match_status"))
        if key in seen:
            continue
        seen.add(key)
        kept.append(row)
    return kept


def _franchise_window_games(schedule: list[dict[str, Any]], teams: list[dict[str, Any]]) -> list[dict[str, Any]]:
    nba_ids = {
        (int(team["season"]), str(team["team_id"]))
        for team in teams
        if team.get("is_nba") is True and team.get("team_id")
    }
    start = date.fromisoformat(PRICE_WINDOW_START)
    end = date.fromisoformat(PRICE_WINDOW_END)
    games = []
    for game in schedule:
        game_date = _as_date(game.get("game_date"))
        season = game.get("season")
        home = game.get("home_team_id")
        away = game.get("away_team_id")
        if game_date is None or season is None or not home or not away:
            continue
        if not (start <= game_date <= end):
            continue
        if (int(season), str(home)) in nba_ids and (int(season), str(away)) in nba_ids:
            games.append(game)
    return games


def reconcile(rows: list[dict[str, Any]]) -> dict[str, Any]:
    """Count set A and set B without treating the two published 2,733 figures as the same events."""

    pair_rows = [
        row for row in rows
        if row["match_method"] in PAIR_METHODS and row["match_status"] != "unmatched_polymarket" and row.get("nba_game_id")
    ]
    # A pair event can have multiple rows only when ambiguous. Count distinct events once
    # using the first row's date and time flags.
    by_event: dict[str, dict[str, Any]] = {}
    for row in pair_rows:
        by_event.setdefault(row["polymarket_event_id"], row)
    set_a = set()
    set_b = set()
    for event_id, row in by_event.items():
        game_date = row.get("nba_game_date")
        inside = game_date is not None and date.fromisoformat(PRICE_WINDOW_START) <= game_date <= date.fromisoformat(PRICE_WINDOW_END)
        equal = (
            _as_utc(row.get("polymarket_game_start_time_utc")) is not None
            and _as_utc(row.get("nba_scheduled_start_utc")) is not None
            and _as_utc(row["polymarket_game_start_time_utc"]) == _as_utc(row["nba_scheduled_start_utc"])
        )
        if inside:
            set_a.add(event_id)
        if equal:
            set_b.add(event_id)
    high = [row for row in rows if row["match_status"] == "high_confidence"]
    return {
        "pair_slug_matched_events": len(by_event),
        "set_a_in_window_pair_slug": len(set_a),
        "set_b_exact_scheduled_start": len(set_b),
        "intersection": len(set_a & set_b),
        "only_a": len(set_a - set_b),
        "only_b": len(set_b - set_a),
        "high_confidence": len(high),
        "high_confidence_events": len({row["polymarket_event_id"] for row in high}),
        "high_confidence_games": len({row["nba_game_id"] for row in high}),
        "candidate_unresolved": sum(1 for row in rows if row["match_status"] == "candidate_unresolved"),
        "rejected_ambiguous": sum(1 for row in rows if row["match_status"] == "rejected_ambiguous"),
        "unmatched_polymarket": sum(1 for row in rows if row["match_status"] == "unmatched_polymarket"),
        "unmatched_nba": sum(1 for row in rows if row["match_status"] == "unmatched_nba"),
        "rows": len(rows),
    }
