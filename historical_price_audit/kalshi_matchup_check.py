#!/usr/bin/env python3
"""Check 2024-25 NBA matchups against Kalshi and summarize historical market intervals."""

from __future__ import annotations

import csv
import json
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from statistics import median
from typing import Any

import requests

BASE = "https://external-api.kalshi.com/trade-api/v2"
ROOT = Path(__file__).resolve().parents[2]
INPUT_CSV = ROOT / "nba_2024_25_matchups.csv"
SUMMARY_CSV = ROOT / "nba_2024_25_kalshi_summary.csv"
PRICES_CSV = ROOT / "nba_2024_25_kalshi_prices.csv"
AUDIT_JSON = Path(__file__).resolve().parent / "output" / "kalshi_matchup_check.json"

TEAM_ABBR = {
    "Atlanta Hawks": "ATL",
    "Boston Celtics": "BOS",
    "Brooklyn Nets": "BKN",
    "Charlotte Hornets": "CHA",
    "Chicago Bulls": "CHI",
    "Cleveland Cavaliers": "CLE",
    "Dallas Mavericks": "DAL",
    "Denver Nuggets": "DEN",
    "Detroit Pistons": "DET",
    "Golden State Warriors": "GSW",
    "Houston Rockets": "HOU",
    "Indiana Pacers": "IND",
    "LA Clippers": "LAC",
    "Los Angeles Clippers": "LAC",
    "Los Angeles Lakers": "LAL",
    "Memphis Grizzlies": "MEM",
    "Miami Heat": "MIA",
    "Milwaukee Bucks": "MIL",
    "Minnesota Timberwolves": "MIN",
    "New Orleans Pelicans": "NOP",
    "New York Knicks": "NYK",
    "Oklahoma City Thunder": "OKC",
    "Orlando Magic": "ORL",
    "Philadelphia 76ers": "PHI",
    "Phoenix Suns": "PHX",
    "Portland Trail Blazers": "POR",
    "Sacramento Kings": "SAC",
    "San Antonio Spurs": "SAS",
    "Toronto Raptors": "TOR",
    "Utah Jazz": "UTA",
    "Washington Wizards": "WAS",
}

TEAM_LABELS = {
    "ATL": {"atlanta"},
    "BOS": {"boston"},
    "BKN": {"brooklyn"},
    "CHA": {"charlotte"},
    "CHI": {"chicago"},
    "CLE": {"cleveland"},
    "DAL": {"dallas"},
    "DEN": {"denver"},
    "DET": {"detroit"},
    "GSW": {"golden state"},
    "HOU": {"houston"},
    "IND": {"indiana"},
    "LAC": {"los angeles c", "la clippers", "clippers"},
    "LAL": {"los angeles l", "lakers"},
    "MEM": {"memphis"},
    "MIA": {"miami"},
    "MIL": {"milwaukee"},
    "MIN": {"minnesota"},
    "NOP": {"new orleans"},
    "NYK": {"new york"},
    "OKC": {"oklahoma city"},
    "ORL": {"orlando"},
    "PHI": {"philadelphia"},
    "PHX": {"phoenix"},
    "POR": {"portland"},
    "SAC": {"sacramento"},
    "SAS": {"san antonio"},
    "TOR": {"toronto"},
    "UTA": {"utah"},
    "WAS": {"washington"},
}

MONTHS = ["JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC"]
NATIVE_INTERVALS = ((1, "1_minute"), (60, "1_hour"), (1440, "1_day"))
PROBE_INTERVALS = (5, 10)
SERIES = ("KXNBAGAME", "KXNBASPREAD", "KXNBATOTAL")

SUMMARY_FIELDS = [
    "game_id",
    "game_date",
    "away_team",
    "home_team",
    "on_kalshi",
    "match_note",
    "series_ticker",
    "event_ticker",
    "market_ticker",
    "contract_team",
    "contract_team_abbr",
    "contract_side",
    "yes_sub_title",
    "no_sub_title",
    "market_title",
    "market_status",
    "market_result",
    "rules_primary",
    "expected_expiration_time_utc",
    "open_time_utc",
    "close_time_utc",
    "settlement_ts_utc",
    "market_volume",
    "market_open_interest",
    "period_interval_minutes",
    "interval_label",
    "interval_native",
    "interval_available",
    "interval_http_status",
    "observation_count",
    "first_timestamp_utc",
    "last_timestamp_utc",
    "timestamps_unique",
    "timestamps_ordered",
    "duplicate_timestamps_removed",
    "raw_timestamps_already_ordered",
    "observations_with_yes_bid",
    "observations_with_yes_ask",
    "observations_with_traded_price",
    "observations_with_volume",
    "observations_with_open_interest",
    "first_yes_bid",
    "first_yes_ask",
    "last_yes_bid",
    "last_yes_ask",
    "candle_volume_sum",
    "last_open_interest",
    "median_gap_seconds",
    "min_gap_seconds",
    "native_intervals_with_data",
    "unsupported_intervals_checked",
    "missing_prices_left_blank",
]

PRICE_FIELDS = [
    "game_id",
    "game_date",
    "away_team",
    "home_team",
    "event_ticker",
    "market_ticker",
    "contract_team",
    "contract_team_abbr",
    "contract_side",
    "yes_sub_title",
    "period_interval_minutes",
    "interval_label",
    "timestamp_utc",
    "timestamp_unix",
    "yes_bid",
    "yes_ask",
    "yes_bid_open",
    "yes_bid_high",
    "yes_bid_low",
    "yes_ask_open",
    "yes_ask_high",
    "yes_ask_low",
    "traded_price",
    "traded_price_open",
    "traded_price_high",
    "traded_price_low",
    "traded_price_mean",
    "traded_price_available",
    "volume",
    "open_interest",
]


class Client:
    def __init__(self) -> None:
        self.session = requests.Session()
        self.session.headers.update(
            {"Accept": "application/json", "User-Agent": "tradelab-ai-kalshi-matchup-check/1.0"}
        )
        self.request_count = 0
        self._next_allowed = 0.0

    def get(self, path: str, params: dict[str, Any] | None = None, allow: set[int] | None = None) -> tuple[int, Any]:
        allowed = allow or set()
        last_error = None
        for attempt in range(1, 6):
            delay = self._next_allowed - time.monotonic()
            if delay > 0:
                time.sleep(delay)
            self._next_allowed = time.monotonic() + 0.16
            self.request_count += 1
            try:
                response = self.session.get(BASE + path, params=params, timeout=(10, 45))
            except (requests.Timeout, requests.ConnectionError) as exc:
                last_error = exc
                time.sleep(min(0.6 * (2 ** (attempt - 1)), 8.0))
                continue
            if response.status_code in {408, 425, 429, 500, 502, 503, 504} and attempt < 5:
                retry_after = response.headers.get("Retry-After")
                try:
                    time.sleep(min(float(retry_after), 20.0) if retry_after else min(0.6 * (2 ** (attempt - 1)), 8.0))
                except ValueError:
                    time.sleep(min(0.6 * (2 ** (attempt - 1)), 8.0))
                continue
            if response.status_code >= 400 and response.status_code not in allowed:
                raise RuntimeError(f"GET {path} failed with {response.status_code}: {response.text[:400]}")
            if not response.content:
                return response.status_code, None
            try:
                return response.status_code, response.json()
            except ValueError:
                return response.status_code, {"_text": response.text[:400]}
        raise RuntimeError(f"GET {path} failed after retries: {last_error}")


def parse_time(value: Any) -> datetime | None:
    if value in (None, ""):
        return None
    if isinstance(value, (int, float)):
        return datetime.fromtimestamp(float(value), timezone.utc)
    text = str(value).strip().replace("Z", "+00:00")
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def iso(value: datetime | None) -> str:
    if value is None:
        return ""
    return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def iso_from_unix(ts: int) -> str:
    return datetime.fromtimestamp(int(ts), timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def blank_if_missing(value: Any) -> str:
    if value is None or value == "":
        return ""
    return str(value)


def nested_value(block: Any, key: str) -> str:
    if not isinstance(block, dict):
        return ""
    return blank_if_missing(block.get(key))


def ticker_date(day: datetime) -> str:
    return f"{day.strftime('%y')}{MONTHS[day.month - 1]}{day.strftime('%d')}"


def label_matches(abbr: str, text: str) -> bool:
    lowered = (text or "").strip().lower()
    if not lowered:
        return False
    return any(token in lowered or lowered in token for token in TEAM_LABELS.get(abbr, set()))


def market_matches_game(market: dict[str, Any], away_abbr: str, home_abbr: str, game_date: str) -> bool:
    labels = [
        str(market.get("yes_sub_title") or ""),
        str(market.get("no_sub_title") or ""),
        str(market.get("title") or ""),
        str(market.get("rules_primary") or ""),
    ]
    blob = " ".join(labels).lower()
    away_ok = label_matches(away_abbr, blob) or away_abbr.lower() in str(market.get("ticker") or "").lower()
    home_ok = label_matches(home_abbr, blob) or home_abbr.lower() in str(market.get("ticker") or "").lower()
    if not (away_ok and home_ok):
        return False
    rules = str(market.get("rules_primary") or "")
    # Prefer an explicit scheduled date when the rules include one.
    try:
        scheduled = datetime.strptime(game_date, "%Y-%m-%d")
    except ValueError:
        return True
    month_name = scheduled.strftime("%b")
    expected = f"{month_name} {scheduled.day}, {scheduled.year}"
    expected_long = f"{scheduled.strftime('%B')} {scheduled.day}, {scheduled.year}"
    if "scheduled for" in rules.lower():
        return expected.lower() in rules.lower() or expected_long.lower() in rules.lower() or game_date in rules
    return True


def contract_team_name(abbr: str, yes_sub_title: str, away_team: str, home_team: str, away_abbr: str, home_abbr: str) -> str:
    if abbr == away_abbr:
        return away_team
    if abbr == home_abbr:
        return home_team
    if label_matches(away_abbr, yes_sub_title):
        return away_team
    if label_matches(home_abbr, yes_sub_title):
        return home_team
    return yes_sub_title


def fetch_event_markets(client: Client, event_ticker: str) -> list[dict[str, Any]]:
    markets: list[dict[str, Any]] = []
    for path in ("/historical/markets", "/markets"):
        cursor = None
        seen: set[str] = set()
        for _ in range(20):
            params: dict[str, Any] = {"event_ticker": event_ticker, "limit": 200}
            if cursor:
                params["cursor"] = cursor
            status, payload = client.get(path, params, allow={404})
            if status == 404 or not isinstance(payload, dict):
                break
            page = payload.get("markets") or []
            markets.extend(page)
            cursor = payload.get("cursor") or ""
            if not cursor or not page or cursor in seen:
                break
            seen.add(cursor)
    by_ticker: dict[str, dict[str, Any]] = {}
    for market in markets:
        ticker = market.get("ticker")
        if ticker:
            by_ticker[str(ticker)] = market
    return list(by_ticker.values())


def fetch_market(client: Client, ticker: str) -> dict[str, Any] | None:
    status, payload = client.get(f"/historical/markets/{ticker}", allow={404})
    if status == 200 and isinstance(payload, dict) and isinstance(payload.get("market"), dict):
        return payload["market"]
    status, payload = client.get(f"/markets/{ticker}", allow={404})
    if status == 200 and isinstance(payload, dict) and isinstance(payload.get("market"), dict):
        return payload["market"]
    return None


def candle_windows(start_ts: int, end_ts: int, period_interval: int) -> list[tuple[int, int]]:
    if end_ts <= start_ts:
        return [(start_ts, end_ts)]
    span = max(period_interval * 60 * 4900, period_interval * 60)
    windows: list[tuple[int, int]] = []
    cursor = start_ts
    while cursor < end_ts:
        window_end = min(end_ts, cursor + span)
        windows.append((cursor, window_end))
        if window_end >= end_ts:
            break
        cursor = window_end
    return windows


def fetch_candles(
    client: Client,
    ticker: str,
    series_ticker: str,
    start_ts: int,
    end_ts: int,
    period_interval: int,
) -> dict[str, Any]:
    raw: list[dict[str, Any]] = []
    statuses: list[int] = []
    source = ""
    errors: list[str] = []
    for window_start, window_end in candle_windows(start_ts, end_ts, period_interval):
        params = {"start_ts": window_start, "end_ts": window_end, "period_interval": period_interval}
        status, payload = client.get(
            f"/historical/markets/{ticker}/candlesticks",
            params,
            allow={400, 404},
        )
        statuses.append(status)
        candles = payload.get("candlesticks") if isinstance(payload, dict) else None
        if status == 200 and candles:
            raw.extend(candles)
            source = "historical"
            continue
        if status == 400:
            errors.append(json.dumps(payload)[:300])
            continue
        live_status, live_payload = client.get(
            f"/series/{series_ticker}/markets/{ticker}/candlesticks",
            params,
            allow={400, 404},
        )
        statuses.append(live_status)
        live_candles = live_payload.get("candlesticks") if isinstance(live_payload, dict) else None
        if live_status == 200 and live_candles:
            raw.extend(live_candles)
            source = source or "live"
        elif live_status == 400:
            errors.append(json.dumps(live_payload)[:300])
        elif status == 200 and not candles:
            source = source or "historical"
    raw_ts = [int(c["end_period_ts"]) for c in raw if c.get("end_period_ts") is not None]
    raw_ordered = raw_ts == sorted(raw_ts)
    by_ts: dict[int, dict[str, Any]] = {}
    duplicates = 0
    for candle in raw:
        ts = candle.get("end_period_ts")
        if ts is None:
            continue
        key = int(ts)
        if key in by_ts:
            duplicates += 1
        by_ts[key] = candle
    ordered = [by_ts[key] for key in sorted(by_ts)]
    return {
        "candlesticks": ordered,
        "raw_count": len(raw),
        "duplicates_removed": duplicates,
        "raw_ordered": raw_ordered,
        "statuses": statuses,
        "source": source or ("none" if not ordered else source),
        "errors": errors,
        "http_status": statuses[-1] if statuses else None,
    }


def candle_row(game: dict[str, str], market: dict[str, Any], candle: dict[str, Any], interval: int, label: str, contract: dict[str, str]) -> dict[str, str]:
    ts = int(candle["end_period_ts"])
    traded = nested_value(candle.get("price"), "close")
    return {
        "game_id": game["game_id"],
        "game_date": game["date"],
        "away_team": game["away_team"],
        "home_team": game["home_team"],
        "event_ticker": str(market.get("event_ticker") or ""),
        "market_ticker": str(market.get("ticker") or ""),
        "contract_team": contract["contract_team"],
        "contract_team_abbr": contract["contract_team_abbr"],
        "contract_side": "YES",
        "yes_sub_title": str(market.get("yes_sub_title") or ""),
        "period_interval_minutes": str(interval),
        "interval_label": label,
        "timestamp_utc": iso_from_unix(ts),
        "timestamp_unix": str(ts),
        "yes_bid": nested_value(candle.get("yes_bid"), "close"),
        "yes_ask": nested_value(candle.get("yes_ask"), "close"),
        "yes_bid_open": nested_value(candle.get("yes_bid"), "open"),
        "yes_bid_high": nested_value(candle.get("yes_bid"), "high"),
        "yes_bid_low": nested_value(candle.get("yes_bid"), "low"),
        "yes_ask_open": nested_value(candle.get("yes_ask"), "open"),
        "yes_ask_high": nested_value(candle.get("yes_ask"), "high"),
        "yes_ask_low": nested_value(candle.get("yes_ask"), "low"),
        "traded_price": traded,
        "traded_price_open": nested_value(candle.get("price"), "open"),
        "traded_price_high": nested_value(candle.get("price"), "high"),
        "traded_price_low": nested_value(candle.get("price"), "low"),
        "traded_price_mean": nested_value(candle.get("price"), "mean"),
        "traded_price_available": "true" if traded else "false",
        "volume": blank_if_missing(candle.get("volume") if candle.get("volume") not in (None, "") else candle.get("volume_fp")),
        "open_interest": blank_if_missing(
            candle.get("open_interest") if candle.get("open_interest") not in (None, "") else candle.get("open_interest_fp")
        ),
    }


def summarize_interval(
    game: dict[str, str],
    market: dict[str, Any] | None,
    contract: dict[str, str] | None,
    interval: int,
    label: str,
    native: bool,
    fetched: dict[str, Any] | None,
    rows: list[dict[str, str]],
    note: str,
    native_with_data: str,
    unsupported: str,
    available: bool,
    http_status: str,
) -> dict[str, str]:
    stamps = [int(row["timestamp_unix"]) for row in rows]
    gaps = [b - a for a, b in zip(stamps, stamps[1:])]
    volumes = []
    for row in rows:
        if row["volume"] != "":
            try:
                volumes.append(float(row["volume"]))
            except ValueError:
                pass
    market = market or {}
    contract = contract or {}
    return {
        "game_id": game["game_id"],
        "game_date": game["date"],
        "away_team": game["away_team"],
        "home_team": game["home_team"],
        "on_kalshi": "true" if market else "false",
        "match_note": note,
        "series_ticker": str(market.get("series_ticker") or (str(market.get("event_ticker") or "").split("-")[0] if market else "")),
        "event_ticker": str(market.get("event_ticker") or ""),
        "market_ticker": str(market.get("ticker") or ""),
        "contract_team": contract.get("contract_team", ""),
        "contract_team_abbr": contract.get("contract_team_abbr", ""),
        "contract_side": "YES" if market else "",
        "yes_sub_title": str(market.get("yes_sub_title") or ""),
        "no_sub_title": str(market.get("no_sub_title") or ""),
        "market_title": str(market.get("title") or ""),
        "market_status": str(market.get("status") or ""),
        "market_result": str(market.get("result") or ""),
        "rules_primary": str(market.get("rules_primary") or ""),
        "expected_expiration_time_utc": iso(parse_time(market.get("expected_expiration_time"))) if market else "",
        "open_time_utc": iso(parse_time(market.get("open_time"))) if market else "",
        "close_time_utc": iso(parse_time(market.get("close_time"))) if market else "",
        "settlement_ts_utc": iso(parse_time(market.get("settlement_ts"))) if market else "",
        "market_volume": blank_if_missing(market.get("volume_fp") if market.get("volume_fp") not in (None, "") else market.get("volume")),
        "market_open_interest": blank_if_missing(
            market.get("open_interest_fp") if market.get("open_interest_fp") not in (None, "") else market.get("open_interest")
        ),
        "period_interval_minutes": str(interval) if interval else "",
        "interval_label": label,
        "interval_native": "true" if native else "false",
        "interval_available": "true" if available else "false",
        "interval_http_status": http_status,
        "observation_count": str(len(rows)),
        "first_timestamp_utc": rows[0]["timestamp_utc"] if rows else "",
        "last_timestamp_utc": rows[-1]["timestamp_utc"] if rows else "",
        "timestamps_unique": "true" if len(stamps) == len(set(stamps)) else ("false" if stamps else ""),
        "timestamps_ordered": "true" if stamps == sorted(stamps) else ("false" if stamps else ""),
        "duplicate_timestamps_removed": str((fetched or {}).get("duplicates_removed", "")) if fetched else "",
        "raw_timestamps_already_ordered": (
            "true" if fetched and fetched.get("raw_ordered") else ("false" if fetched else "")
        ),
        "observations_with_yes_bid": str(sum(1 for row in rows if row["yes_bid"] != "")),
        "observations_with_yes_ask": str(sum(1 for row in rows if row["yes_ask"] != "")),
        "observations_with_traded_price": str(sum(1 for row in rows if row["traded_price"] != "")),
        "observations_with_volume": str(sum(1 for row in rows if row["volume"] != "")),
        "observations_with_open_interest": str(sum(1 for row in rows if row["open_interest"] != "")),
        "first_yes_bid": rows[0]["yes_bid"] if rows else "",
        "first_yes_ask": rows[0]["yes_ask"] if rows else "",
        "last_yes_bid": rows[-1]["yes_bid"] if rows else "",
        "last_yes_ask": rows[-1]["yes_ask"] if rows else "",
        "candle_volume_sum": f"{sum(volumes):.2f}" if volumes else "",
        "last_open_interest": rows[-1]["open_interest"] if rows else "",
        "median_gap_seconds": str(median(gaps)) if gaps else "",
        "min_gap_seconds": str(min(gaps)) if gaps else "",
        "native_intervals_with_data": native_with_data,
        "unsupported_intervals_checked": unsupported,
        "missing_prices_left_blank": "true",
    }


def find_game_markets(client: Client, game: dict[str, str]) -> tuple[list[dict[str, Any]], list[str]]:
    away_abbr = TEAM_ABBR[game["away_team"]]
    home_abbr = TEAM_ABBR[game["home_team"]]
    game_day = datetime.strptime(game["date"], "%Y-%m-%d")
    searched: list[str] = []
    found: dict[str, dict[str, Any]] = {}
    for delta in (-1, 0, 1):
        day = game_day + timedelta(days=delta)
        stamp = ticker_date(day)
        for series in SERIES:
            for left, right in ((away_abbr, home_abbr), (home_abbr, away_abbr)):
                event_ticker = f"{series}-{stamp}{left}{right}"
                searched.append(event_ticker)
                for market in fetch_event_markets(client, event_ticker):
                    ticker = str(market.get("ticker") or "")
                    if not ticker:
                        continue
                    detailed = fetch_market(client, ticker) or market
                    if market_matches_game(detailed, away_abbr, home_abbr, game["date"]):
                        found[ticker] = detailed
    return list(found.values()), searched


def market_window(market: dict[str, Any]) -> tuple[int, int]:
    start = parse_time(market.get("open_time")) or parse_time(market.get("created_time")) or datetime.now(timezone.utc)
    end = (
        parse_time(market.get("settlement_ts"))
        or parse_time(market.get("close_time"))
        or parse_time(market.get("expected_expiration_time"))
        or start + timedelta(days=2)
    )
    start_ts = int(start.timestamp()) - 120
    end_ts = int(end.timestamp()) + 120
    if end_ts <= start_ts:
        end_ts = start_ts + 3600
    return start_ts, end_ts


def probe_unsupported(client: Client, ticker: str, start_ts: int, end_ts: int) -> str:
    notes = []
    probe_end = min(end_ts, start_ts + 3600)
    for interval in PROBE_INTERVALS:
        status, payload = client.get(
            f"/historical/markets/{ticker}/candlesticks",
            {"start_ts": start_ts, "end_ts": probe_end, "period_interval": interval},
            allow={400, 404},
        )
        if status == 200 and isinstance(payload, dict):
            notes.append(f"{interval}m:accepted:{len(payload.get('candlesticks') or [])}")
        else:
            notes.append(f"{interval}m:rejected:{status}")
    return ";".join(notes)


def main() -> None:
    with INPUT_CSV.open(newline="", encoding="utf-8") as handle:
        games = list(csv.DictReader(handle))

    client = Client()
    summary_rows: list[dict[str, str]] = []
    price_rows: list[dict[str, str]] = []
    audit: dict[str, Any] = {"games": []}

    for game in games:
        markets, searched = find_game_markets(client, game)
        markets.sort(key=lambda row: str(row.get("ticker") or ""))
        game_audit = {
            "game_id": game["game_id"],
            "searched_events": searched,
            "matched_tickers": [m.get("ticker") for m in markets],
        }
        if not markets:
            summary_rows.append(
                summarize_interval(
                    game,
                    None,
                    None,
                    0,
                    "",
                    False,
                    None,
                    [],
                    "No Kalshi market found for this game on KXNBAGAME, KXNBASPREAD, or KXNBATOTAL.",
                    "",
                    "",
                    False,
                    "",
                )
            )
            audit["games"].append(game_audit)
            print(f"{game['game_id']} {game['date']} {game['away_team']} @ {game['home_team']}: not on Kalshi")
            continue

        away_abbr = TEAM_ABBR[game["away_team"]]
        home_abbr = TEAM_ABBR[game["home_team"]]
        print(f"{game['game_id']} matched {[m.get('ticker') for m in markets]}")

        for market in markets:
            ticker = str(market.get("ticker") or "")
            abbr = ticker.split("-")[-1]
            contract = {
                "contract_team_abbr": abbr,
                "contract_team": contract_team_name(
                    abbr,
                    str(market.get("yes_sub_title") or ""),
                    game["away_team"],
                    game["home_team"],
                    away_abbr,
                    home_abbr,
                ),
            }
            series_ticker = str(market.get("event_ticker") or ticker).split("-")[0]
            market["series_ticker"] = series_ticker
            start_ts, end_ts = market_window(market)
            unsupported = probe_unsupported(client, ticker, start_ts, end_ts)
            interval_results: dict[int, list[dict[str, str]]] = {}
            fetched_by_interval: dict[int, dict[str, Any]] = {}
            for interval, label in NATIVE_INTERVALS:
                fetched = fetch_candles(client, ticker, series_ticker, start_ts, end_ts, interval)
                fetched_by_interval[interval] = fetched
                rows = [
                    candle_row(game, market, candle, interval, label, contract)
                    for candle in fetched["candlesticks"]
                ]
                # Keep only observed candles, ordered and unique by construction.
                rows.sort(key=lambda row: int(row["timestamp_unix"]))
                interval_results[interval] = rows
                price_rows.extend(rows)
            native_with_data = ",".join(
                label for interval, label in NATIVE_INTERVALS if interval_results[interval]
            )
            for interval, label in NATIVE_INTERVALS:
                rows = interval_results[interval]
                fetched = fetched_by_interval[interval]
                summary_rows.append(
                    summarize_interval(
                        game,
                        market,
                        contract,
                        interval,
                        label,
                        True,
                        fetched,
                        rows,
                        "Matched by scheduled date and both teams.",
                        native_with_data,
                        unsupported,
                        bool(rows),
                        str(fetched.get("http_status") or ""),
                    )
                )
            for interval in PROBE_INTERVALS:
                accepted = f"{interval}m:accepted" in unsupported
                summary_rows.append(
                    summarize_interval(
                        game,
                        market,
                        contract,
                        interval,
                        f"{interval}_minute",
                        False,
                        None,
                        [],
                        "Unsupported native interval probe. No prices were synthesized.",
                        native_with_data,
                        unsupported,
                        accepted,
                        "200" if accepted else "400",
                    )
                )
        audit["games"].append(game_audit)

    price_rows.sort(
        key=lambda row: (
            row["game_date"],
            row["game_id"],
            row["market_ticker"],
            int(row["period_interval_minutes"]),
            int(row["timestamp_unix"]),
        )
    )

    with SUMMARY_CSV.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=SUMMARY_FIELDS)
        writer.writeheader()
        writer.writerows(summary_rows)

    with PRICES_CSV.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=PRICE_FIELDS)
        writer.writeheader()
        writer.writerows(price_rows)

    audit["request_count"] = client.request_count
    audit["summary_rows"] = len(summary_rows)
    audit["price_rows"] = len(price_rows)
    audit["generated_at"] = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    AUDIT_JSON.parent.mkdir(parents=True, exist_ok=True)
    AUDIT_JSON.write_text(json.dumps(audit, indent=2), encoding="utf-8")
    print(f"wrote {SUMMARY_CSV} ({len(summary_rows)} rows)")
    print(f"wrote {PRICES_CSV} ({len(price_rows)} rows)")
    print(f"requests {client.request_count}")


if __name__ == "__main__":
    main()
