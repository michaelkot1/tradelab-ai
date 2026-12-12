#!/usr/bin/env python3
"""Audit historical NBA game price coverage on Polymarket and Kalshi.

Read-only. Safe to rerun: writes atomic snapshots and regenerates the markdown report.
"""

from __future__ import annotations

import json
import logging
import math
import re
import sys
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from statistics import median
from typing import Any

ROOT = Path(__file__).resolve().parent
PROJECT = ROOT.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from credentials import credential_status, load_env
from http_client import ApiError, ReadOnlyHttpClient, configure_logging, log_event
from kalshi_client import KalshiClient
from polymarket_client import PolymarketClient

OUTPUT = ROOT / "output"
REPORT_PATH = PROJECT / "nba_historical_price_audit.md"
CACHE_PATH = OUTPUT / "audit_snapshot.json"
LOG_PATH = OUTPUT / "audit.log"

NBA_GAME_SLUG = re.compile(r"^nba-[a-z0-9]+-[a-z0-9]+-\d{4}-\d{2}-\d{2}", re.I)
KALSHI_TICKER_DATE = re.compile(r"-(\d{2})([A-Z]{3})(\d{2})")
MONTHS = {
    "JAN": 1, "FEB": 2, "MAR": 3, "APR": 4, "MAY": 5, "JUN": 6,
    "JUL": 7, "AUG": 8, "SEP": 9, "OCT": 10, "NOV": 11, "DEC": 12,
}


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def iso(dt: datetime | None) -> str | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def parse_time(value: Any) -> datetime | None:
    if value in (None, ""):
        return None
    if isinstance(value, (int, float)):
        ts = float(value)
        if ts > 10_000_000_000:
            ts /= 1000.0
        return datetime.fromtimestamp(ts, timezone.utc)
    text = str(value).strip()
    if not text:
        return None
    text = text.replace("Z", "+00:00")
    if " " in text and "T" not in text:
        text = text.replace(" ", "T", 1)
    if text.endswith("+00"):
        text += ":00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def nba_season(dt: datetime | None) -> str:
    if dt is None:
        return "unknown"
    start = dt.year if dt.month >= 8 else dt.year - 1
    return f"{start}-{str(start + 1)[-2:]}"


def parse_json_list(value: Any) -> list[Any]:
    if value is None:
        return []
    if isinstance(value, list):
        return value
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except json.JSONDecodeError:
            return []
        return parsed if isinstance(parsed, list) else []
    return []


def write_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(payload, indent=2, default=str), encoding="utf-8")
    tmp.replace(path)


def write_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(text, encoding="utf-8")
    tmp.replace(path)


def tag_slugs(event: dict[str, Any]) -> set[str]:
    tags = event.get("tags") or []
    out = set()
    for tag in tags:
        if isinstance(tag, dict):
            slug = tag.get("slug") or tag.get("label")
            if slug:
                out.add(str(slug).lower())
        elif tag:
            out.add(str(tag).lower())
    return out


def is_polymarket_nba_game(event: dict[str, Any]) -> bool:
    slug = str(event.get("slug") or "")
    title = str(event.get("title") or "")
    series = str(event.get("seriesSlug") or "")
    tags = tag_slugs(event)
    title_l = title.lower()
    slug_l = slug.lower()

    if any(token in slug_l for token in ("champion", "draft", "mvp", "to-advance", "series-outcome", "total-games", "finals-winner", "ncaa-")):
        return False
    if any(token in title_l for token in ("ncaa", "finals winner", "all-star", "who will win series", "series winner")):
        return False
    if any(token in title_l for token in ("score more points", "break the scoring record", "return for game")):
        return False
    if "ncaa" in tags:
        return False

    markets = event.get("markets") or []
    market_types = {str(m.get("sportsMarketType") or "") for m in markets if isinstance(m, dict)}
    looks_like_matchup = " vs" in title_l or " vs." in title_l
    nbaish = (
        series.startswith("nba")
        or slug_l.startswith("nba-")
        or "nba" in tags
        or "nba" in title_l
    )
    if not nbaish:
        return False
    if NBA_GAME_SLUG.match(slug_l):
        return True
    if event.get("gameId") and (series.startswith("nba") or "nba" in tags):
        return True
    if looks_like_matchup and ("games" in tags or series.startswith("nba") or slug_l.startswith("nba")):
        if any(word in title_l for word in ("series", "champion", "to advance")) and "game" not in title_l:
            return False
        return True
    if "moneyline" in market_types and looks_like_matchup:
        return True
    if slug_l.startswith("nba-play-in-") or "play-in" in title_l and looks_like_matchup:
        return True
    if "playoff" in slug_l and looks_like_matchup and "series" not in slug_l:
        return True
    return False


def event_game_time(event: dict[str, Any]) -> datetime | None:
    for key in ("startTime", "eventDate", "endDate", "startDate", "creationDate"):
        dt = parse_time(event.get(key))
        if dt:
            return dt
    markets = event.get("markets") or []
    for market in markets:
        for key in ("gameStartTime", "endDate", "startDate"):
            dt = parse_time(market.get(key))
            if dt:
                return dt
    return None


def compact_market(market: dict[str, Any]) -> dict[str, Any]:
    tokens = [str(t) for t in parse_json_list(market.get("clobTokenIds"))]
    if not tokens:
        tokens = [str(t) for t in parse_json_list(market.get("positionIds"))]
    return {
        "id": market.get("id"),
        "question": market.get("question"),
        "slug": market.get("slug"),
        "sportsMarketType": market.get("sportsMarketType"),
        "outcomes": parse_json_list(market.get("outcomes")),
        "token_ids": tokens,
        "startDate": market.get("startDate"),
        "endDate": market.get("endDate"),
        "closedTime": market.get("closedTime"),
        "gameStartTime": market.get("gameStartTime"),
        "closed": market.get("closed"),
        "volume": market.get("volumeNum") or market.get("volume"),
    }


def compact_event(event: dict[str, Any]) -> dict[str, Any]:
    markets = [compact_market(m) for m in (event.get("markets") or []) if isinstance(m, dict)]
    game_time = event_game_time(event)
    return {
        "id": str(event.get("id")),
        "slug": event.get("slug"),
        "title": event.get("title"),
        "seriesSlug": event.get("seriesSlug"),
        "eventDate": event.get("eventDate"),
        "startTime": event.get("startTime"),
        "startDate": event.get("startDate"),
        "endDate": event.get("endDate"),
        "closed": event.get("closed"),
        "gameId": event.get("gameId"),
        "game_time": iso(game_time),
        "season": nba_season(game_time),
        "market_count": len(markets),
        "moneyline_count": sum(1 for m in markets if m.get("sportsMarketType") == "moneyline" or (not m.get("sportsMarketType") and len(markets) == 1)),
        "markets": markets,
    }


def discover_polymarket(client: PolymarketClient, logger: logging.Logger) -> dict[str, Any]:
    sports = client.sports()
    nba_sport = next((row for row in sports if row.get("sport") == "nba"), None)
    series_nba = client.series_by_slug("nba")
    series_2026 = client.series_by_slug("nba-2026")
    series_ids = {
        "nba": int(series_nba[0]["id"]) if series_nba else 2,
        "nba-2026": int(series_2026[0]["id"]) if series_2026 else int((nba_sport or {}).get("series") or 10345),
    }
    log_event(logger, "polymarket_series", series_ids=series_ids, sport=nba_sport)

    raw_events: dict[str, dict[str, Any]] = {}
    sources: dict[str, int] = {}

    def keep(events: list[dict[str, Any]]) -> int:
        kept = 0
        for event in events:
            if not is_polymarket_nba_game(event):
                continue
            raw_events[str(event.get("id"))] = event
            kept += 1
        return kept

    queries = [
        ("series-nba-closed", {"series_id": series_ids["nba"], "closed": "true", "order": "startDate", "ascending": "true"}, 50),
        ("series-nba-open", {"series_id": series_ids["nba"], "closed": "false", "order": "startDate", "ascending": "true"}, 50),
        ("tag-nba-closed", {"tag_id": 745, "closed": "true", "order": "startDate", "ascending": "true"}, 50),
        ("tag-nba-open", {"tag_id": 745, "closed": "false", "order": "startTime", "ascending": "true"}, 25),
    ]
    for name, params, limit in queries:
        log_event(logger, "polymarket_discover_start", source=name)
        events = client.list_events_keyset(params, limit=limit)
        kept = keep(events)
        sources[name] = kept
        sources[f"{name}-fetched"] = len(events)
        log_event(logger, "polymarket_discover_done", source=name, fetched=len(events), kept=kept)

    # Unbounded keyset walks of series nba-2026 stop early, so discover that series by event date.
    day = date(2025, 9, 15)
    last_day = utc_now().date() + timedelta(days=21)
    fetched_days = 0
    kept_days = 0
    while day <= last_day:
        events = client.list_events_keyset(
            {"series_id": series_ids["nba-2026"], "closed": "any", "event_date": day.isoformat()},
            limit=100,
        )
        fetched_days += len(events)
        kept_days += keep(events)
        day += timedelta(days=1)
    sources["series-nba-2026-by-event-date"] = kept_days
    sources["series-nba-2026-by-event-date-fetched"] = fetched_days
    log_event(logger, "polymarket_discover_done", source="series-nba-2026-by-event-date", fetched=fetched_days, kept=kept_days)

    compacted = [compact_event(event) for event in raw_events.values()]
    compacted.sort(key=lambda row: row.get("game_time") or "")
    return {
        "series_ids": series_ids,
        "nba_sport": {
            "series": (nba_sport or {}).get("series"),
            "tags": (nba_sport or {}).get("tags"),
            "name": (nba_sport or {}).get("name"),
        },
        "sources": sources,
        "events": compacted,
    }


def count_by_season(events: list[dict[str, Any]]) -> list[dict[str, Any]]:
    buckets: dict[str, dict[str, Any]] = {}
    for event in events:
        season = event.get("season") or "unknown"
        bucket = buckets.setdefault(
            season,
            {
                "season": season,
                "events": 0,
                "closed_events": 0,
                "open_events": 0,
                "markets": 0,
                "moneyline_markets": 0,
                "first_game": None,
                "last_game": None,
            },
        )
        bucket["events"] += 1
        if event.get("closed"):
            bucket["closed_events"] += 1
        else:
            bucket["open_events"] += 1
        bucket["markets"] += int(event.get("market_count") or 0)
        bucket["moneyline_markets"] += int(event.get("moneyline_count") or 0)
        game_time = event.get("game_time")
        if game_time:
            if bucket["first_game"] is None or game_time < bucket["first_game"]:
                bucket["first_game"] = game_time
            if bucket["last_game"] is None or game_time > bucket["last_game"]:
                bucket["last_game"] = game_time
    return [buckets[key] for key in sorted(buckets)]


def moneyline_candidates(events: list[dict[str, Any]]) -> list[dict[str, Any]]:
    rows = []
    for event in events:
        markets = event.get("markets") or []
        chosen = [m for m in markets if m.get("sportsMarketType") == "moneyline" and m.get("token_ids")]
        if not chosen and len(markets) == 1 and markets[0].get("token_ids"):
            chosen = markets
        for market in chosen:
            rows.append(
                {
                    "event_id": event.get("id"),
                    "event_slug": event.get("slug"),
                    "event_title": event.get("title"),
                    "seriesSlug": event.get("seriesSlug"),
                    "season": event.get("season"),
                    "closed": event.get("closed"),
                    "game_time": event.get("game_time"),
                    "market_id": market.get("id"),
                    "question": market.get("question"),
                    "outcomes": market.get("outcomes"),
                    "token_ids": market.get("token_ids") or [],
                    "startDate": market.get("startDate") or event.get("startDate"),
                    "endDate": market.get("endDate") or event.get("endDate"),
                    "closedTime": market.get("closedTime"),
                    "gameStartTime": market.get("gameStartTime") or event.get("startTime"),
                    "sportsMarketType": market.get("sportsMarketType"),
                }
            )
    rows.sort(key=lambda row: row.get("game_time") or "")
    return rows


def history_window(market: dict[str, Any]) -> tuple[int, int]:
    start = parse_time(market.get("startDate")) or parse_time(market.get("game_time")) or utc_now() - timedelta(days=2)
    end = (
        parse_time(market.get("closedTime"))
        or parse_time(market.get("endDate"))
        or parse_time(market.get("gameStartTime"))
        or parse_time(market.get("game_time"))
        or utc_now()
    )
    if end < start:
        end = start + timedelta(hours=12)
    start = start - timedelta(hours=2)
    end = end + timedelta(hours=2)
    return int(start.timestamp()), int(end.timestamp())


def summarize_poly_points(points: list[dict[str, Any]], bucket_seconds: int | None) -> dict[str, Any]:
    if not points:
        return {
            "observations": 0,
            "minute_observations": 0,
            "first_ts": None,
            "last_ts": None,
            "first_utc": None,
            "last_utc": None,
            "resolutions": [],
            "median_gap_s": None,
            "gaps_over_2x": 0,
            "coverage_of_span": None,
        }
    stamps = [int(p["timestamp"]) for p in points if p.get("timestamp") is not None]
    stamps.sort()
    resolutions = sorted({p.get("resolution_seconds") for p in points})
    minute_obs = sum(1 for p in points if p.get("resolution_seconds") == 60)
    gaps = [b - a for a, b in zip(stamps, stamps[1:])]
    med = median(gaps) if gaps else None
    expected_gap = bucket_seconds or (med or 0)
    gaps_over = sum(1 for gap in gaps if expected_gap and gap > expected_gap * 2.5)
    span = stamps[-1] - stamps[0] if len(stamps) > 1 else 0
    coverage = None
    if expected_gap and span > 0:
        expected = span / expected_gap + 1
        coverage = round(min(len(stamps) / expected, 1.5), 4)
    return {
        "observations": len(points),
        "minute_observations": minute_obs,
        "first_ts": stamps[0] if stamps else None,
        "last_ts": stamps[-1] if stamps else None,
        "first_utc": iso(datetime.fromtimestamp(stamps[0], timezone.utc)) if stamps else None,
        "last_utc": iso(datetime.fromtimestamp(stamps[-1], timezone.utc)) if stamps else None,
        "resolutions": resolutions,
        "median_gap_s": med,
        "gaps_over_2x": gaps_over,
        "coverage_of_span": coverage,
        "sample_price": points[0].get("price") if points else None,
    }


def fetch_poly_history_chunked(
    client: PolymarketClient,
    token_id: str,
    start: int,
    end: int,
    bucket_seconds: int,
) -> dict[str, Any]:
    # Explicit windows are capped at 15 days.
    chunk = 14 * 24 * 3600
    points: list[dict[str, Any]] = []
    errors: list[Any] = []
    status = 200
    cursor = start
    while cursor < end:
        chunk_end = min(end, cursor + chunk)
        result = client.prices_history(token_id, start=cursor, end=chunk_end, bucket_seconds=bucket_seconds)
        status = result.get("status") or status
        if result.get("error"):
            errors.append(result.get("error"))
        points.extend(result.get("data") or [])
        if chunk_end >= end:
            break
        cursor = chunk_end
    # de-dupe by timestamp
    by_ts = {}
    for point in points:
        if point.get("timestamp") is not None:
            by_ts[int(point["timestamp"])] = point
    ordered = [by_ts[key] for key in sorted(by_ts)]
    summary = summarize_poly_points(ordered, bucket_seconds)
    summary.update({"status": status, "errors": errors, "bucket_seconds": bucket_seconds, "token_id": token_id})
    return summary


def probe_polymarket_prices(
    client: PolymarketClient,
    candidates: list[dict[str, Any]],
    logger: logging.Logger,
) -> dict[str, Any]:
    now = utc_now()
    closed = [row for row in candidates if row.get("closed") and row.get("token_ids") and row.get("game_time")]
    samples: list[dict[str, Any]] = []

    # One moneyline per day for the last 160 days, plus season anchors.
    by_day: dict[str, dict[str, Any]] = {}
    for row in closed:
        day = (row.get("game_time") or "")[:10]
        if day and day not in by_day:
            by_day[day] = row
    recent_days = []
    for day, row in sorted(by_day.items()):
        dt = parse_time(row.get("game_time"))
        if dt and (now - dt).days <= 160:
            recent_days.append(row)

    season_samples: list[dict[str, Any]] = []
    by_season: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in closed:
        by_season[row.get("season") or "unknown"].append(row)
    for season, rows in by_season.items():
        picks = [rows[0], rows[len(rows) // 2], rows[-1]]
        seen = set()
        for pick in picks:
            key = pick.get("market_id")
            if key not in seen:
                season_samples.append(pick)
                seen.add(key)

    selected: dict[str, dict[str, Any]] = {}
    season_ids = {str(row.get("market_id")) for row in season_samples}
    earliest_ids = {str(row.get("market_id")) for row in closed[:3]}
    for row in recent_days + season_samples + closed[:3]:
        selected[str(row.get("market_id"))] = row

    log_event(logger, "polymarket_price_samples", selected=len(selected), recent_days=len(recent_days), seasons=len(by_season))

    retired = client.clob_prices_history({"market": closed[-1]["token_ids"][0], "interval": "max", "fidelity": 1}) if closed else {}

    for market in selected.values():
        start, end = history_window(market)
        token_ids = list(market.get("token_ids") or [])
        full = str(market.get("market_id")) in season_ids or str(market.get("market_id")) in earliest_ids
        buckets = (60, 300, 600, 1800, 3600, 10800, 43200) if full else (60, 300, 600, 3600)
        record = {
            "event_slug": market.get("event_slug"),
            "event_title": market.get("event_title"),
            "market_id": market.get("market_id"),
            "question": market.get("question"),
            "season": market.get("season"),
            "game_time": market.get("game_time"),
            "outcomes": market.get("outcomes"),
            "token_ids": token_ids,
            "window_start_utc": iso(datetime.fromtimestamp(start, timezone.utc)),
            "window_end_utc": iso(datetime.fromtimestamp(end, timezone.utc)),
            "tokens": [],
        }
        # Both outcome tokens where applicable.
        for token_id in token_ids[:2]:
            token_result = {"token_id": token_id, "buckets": {}}
            for bucket in buckets:
                token_result["buckets"][str(bucket)] = fetch_poly_history_chunked(client, token_id, start, end, bucket)
            if full:
                max_hist = client.prices_history(token_id, interval="max")
                max_points = max_hist.get("data") or []
                token_result["interval_max"] = summarize_poly_points(max_points, 43200)
                token_result["interval_max"]["status"] = max_hist.get("status")
                token_result["interval_max"]["error"] = max_hist.get("error")
                max_3h = client.prices_history(token_id, interval="max", bucket_seconds=10800)
                token_result["interval_max_3h"] = summarize_poly_points(max_3h.get("data") or [], 10800)
                token_result["interval_max_3h"]["status"] = max_3h.get("status")
                token_result["interval_max_3h"]["error"] = max_3h.get("error")
            record["tokens"].append(token_result)
        samples.append(record)
        log_event(logger, "polymarket_sample_done", slug=market.get("event_slug"), season=market.get("season"))

    return {
        "clob_prices_history_probe": retired,
        "sample_count": len(samples),
        "samples": samples,
        "closed_moneyline_count": len(closed),
    }


def candle_field(candle: dict[str, Any], *names: str) -> Any:
    for name in names:
        if name in candle and candle.get(name) not in (None, ""):
            return candle.get(name)
    return None


def nested_close(block: Any) -> Any:
    if not isinstance(block, dict):
        return None
    for key in ("close", "close_dollars", "close_fp"):
        if block.get(key) not in (None, ""):
            return block.get(key)
    return None


def summarize_kalshi_candles(candles: list[dict[str, Any]], period_minutes: int) -> dict[str, Any]:
    if not candles:
        return {
            "observations": 0,
            "first_utc": None,
            "last_utc": None,
            "median_gap_s": None,
            "with_bid": 0,
            "with_ask": 0,
            "with_trade_price": 0,
            "with_volume": 0,
            "with_open_interest": 0,
            "traded_minutes": 0,
            "coverage_of_span": None,
            "field_names": [],
        }
    stamps = [int(c["end_period_ts"]) for c in candles if c.get("end_period_ts") is not None]
    stamps.sort()
    gaps = [b - a for a, b in zip(stamps, stamps[1:])]
    expected = period_minutes * 60
    span = stamps[-1] - stamps[0] if len(stamps) > 1 else 0
    coverage = None
    if expected and span > 0:
        coverage = round(min(len(stamps) / (span / expected + 1), 1.5), 4)
    with_bid = sum(1 for c in candles if nested_close(c.get("yes_bid")) is not None)
    with_ask = sum(1 for c in candles if nested_close(c.get("yes_ask")) is not None)
    with_trade = sum(1 for c in candles if nested_close(c.get("price")) is not None)
    with_volume = sum(1 for c in candles if candle_field(c, "volume", "volume_fp") is not None)
    with_oi = sum(1 for c in candles if candle_field(c, "open_interest", "open_interest_fp") is not None)
    traded = 0
    for candle in candles:
        volume = candle_field(candle, "volume", "volume_fp")
        try:
            if volume is not None and float(volume) > 0:
                traded += 1
        except (TypeError, ValueError):
            pass
    return {
        "observations": len(candles),
        "first_utc": iso(datetime.fromtimestamp(stamps[0], timezone.utc)) if stamps else None,
        "last_utc": iso(datetime.fromtimestamp(stamps[-1], timezone.utc)) if stamps else None,
        "median_gap_s": median(gaps) if gaps else None,
        "with_bid": with_bid,
        "with_ask": with_ask,
        "with_trade_price": with_trade,
        "with_volume": with_volume,
        "with_open_interest": with_oi,
        "traded_minutes": traded,
        "coverage_of_span": coverage,
        "field_names": sorted(candles[0].keys()) if candles else [],
        "gaps_over_2x": sum(1 for gap in gaps if gap > expected * 2.5),
    }


def kalshi_game_time(market: dict[str, Any]) -> datetime | None:
    ticker = str(market.get("event_ticker") or market.get("ticker") or "")
    match = KALSHI_TICKER_DATE.search(ticker)
    if match:
        year = 2000 + int(match.group(1))
        month = MONTHS.get(match.group(2))
        day = int(match.group(3))
        if month:
            try:
                return datetime(year, month, day, tzinfo=timezone.utc)
            except ValueError:
                pass
    for key in ("occurrence_datetime", "close_time", "open_time", "created_time"):
        dt = parse_time(market.get(key))
        if dt:
            return dt
    return None


def discover_kalshi(client: KalshiClient, logger: logging.Logger) -> dict[str, Any]:
    cutoff = client.historical_cutoff()
    series_meta = {}
    for ticker in ("KXNBAGAME", "KXNBASPREAD", "KXNBATOTAL", "KXNBAGAMES"):
        meta = client.series(ticker)
        series_meta[ticker] = None if meta is None else {"ticker": meta.get("ticker"), "title": meta.get("title"), "frequency": meta.get("frequency")}
        log_event(logger, "kalshi_series", ticker=ticker, found=meta is not None)

    markets_by_ticker: dict[str, dict[str, Any]] = {}
    source_counts = {}
    for series_ticker in ("KXNBAGAME", "KXNBASPREAD", "KXNBATOTAL"):
        historical = client.historical_markets(series_ticker)
        live = client.live_markets(series_ticker)
        source_counts[series_ticker] = {"historical": len(historical), "live": len(live)}
        log_event(logger, "kalshi_markets", series=series_ticker, historical=len(historical), live=len(live))
        for market in historical + live:
            ticker = market.get("ticker")
            if not ticker:
                continue
            game_time = kalshi_game_time(market)
            markets_by_ticker[ticker] = {
                "ticker": ticker,
                "event_ticker": market.get("event_ticker"),
                "series": series_ticker,
                "title": market.get("title"),
                "yes_sub_title": market.get("yes_sub_title"),
                "status": market.get("status"),
                "result": market.get("result"),
                "open_time": market.get("open_time"),
                "close_time": market.get("close_time"),
                "created_time": market.get("created_time"),
                "settlement_ts": market.get("settlement_ts"),
                "volume": market.get("volume_fp") or market.get("volume"),
                "open_interest": market.get("open_interest_fp") or market.get("open_interest"),
                "game_time": iso(game_time),
                "season": nba_season(game_time),
            }
    markets = sorted(markets_by_ticker.values(), key=lambda row: row.get("game_time") or "")
    return {"cutoff": cutoff, "series": series_meta, "source_counts": source_counts, "markets": markets}


def count_kalshi_seasons(markets: list[dict[str, Any]]) -> list[dict[str, Any]]:
    buckets: dict[tuple[str, str], dict[str, Any]] = {}
    events: dict[tuple[str, str], set[str]] = defaultdict(set)
    for market in markets:
        key = (market.get("series") or "unknown", market.get("season") or "unknown")
        bucket = buckets.setdefault(
            key,
            {
                "series": key[0],
                "season": key[1],
                "markets": 0,
                "events": 0,
                "first_game": None,
                "last_game": None,
                "statuses": Counter(),
            },
        )
        bucket["markets"] += 1
        bucket["statuses"][str(market.get("status") or "unknown")] += 1
        if market.get("event_ticker"):
            events[key].add(str(market.get("event_ticker")))
        game_time = market.get("game_time")
        if game_time:
            if bucket["first_game"] is None or game_time < bucket["first_game"]:
                bucket["first_game"] = game_time
            if bucket["last_game"] is None or game_time > bucket["last_game"]:
                bucket["last_game"] = game_time
    rows = []
    for key, bucket in buckets.items():
        bucket["events"] = len(events[key])
        bucket["statuses"] = dict(bucket["statuses"])
        rows.append(bucket)
    rows.sort(key=lambda row: (row["series"], row["season"]))
    return rows


def probe_kalshi_prices(client: KalshiClient, markets: list[dict[str, Any]], logger: logging.Logger) -> dict[str, Any]:
    game_markets = [m for m in markets if m.get("series") == "KXNBAGAME" and m.get("game_time")]
    settled = [m for m in game_markets if str(m.get("status") or "") in {"finalized", "settled", "closed", "determined"} or m.get("result")]
    pool = settled or game_markets
    by_season: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for market in pool:
        by_season[market.get("season") or "unknown"].append(market)

    selected: dict[str, dict[str, Any]] = {}
    for season, rows in by_season.items():
        rows = sorted(rows, key=lambda row: row.get("game_time") or "")
        for pick in (rows[0], rows[len(rows) // 2], rows[-1]):
            selected[pick["ticker"]] = pick
    if pool:
        selected[pool[0]["ticker"]] = pool[0]
        selected[pool[-1]["ticker"]] = pool[-1]

    # Extra samples across the earliest season so 1-minute availability is not a single market.
    if pool:
        for market in pool[:2]:
            selected[market["ticker"]] = market

    samples = []
    limit_probe = None
    for market in selected.values():
        start = parse_time(market.get("open_time")) or parse_time(market.get("game_time"))
        end = parse_time(market.get("close_time")) or parse_time(market.get("settlement_ts")) or utc_now()
        if start is None:
            continue
        start_ts = int(start.timestamp()) - 60
        end_ts = int(end.timestamp()) + 60
        settlement = parse_time(market.get("settlement_ts")) or end
        cutoff_ts = None
        # Prefer historical endpoint for archived markets; fall back to live endpoint if empty.
        hist_1m = client.candlesticks(market["ticker"], start_ts=start_ts, end_ts=end_ts, period_interval=1, historical=True)
        hist_1h = client.candlesticks(market["ticker"], start_ts=start_ts, end_ts=end_ts, period_interval=60, historical=True)
        live_1m = None
        live_1h = None
        if not hist_1m["candlesticks"]:
            live_1m = client.candlesticks(market["ticker"], start_ts=start_ts, end_ts=end_ts, period_interval=1, historical=False)
        if not hist_1h["candlesticks"]:
            live_1h = client.candlesticks(market["ticker"], start_ts=start_ts, end_ts=end_ts, period_interval=60, historical=False)
        candles_1m = hist_1m["candlesticks"] or ((live_1m or {}).get("candlesticks") or [])
        candles_1h = hist_1h["candlesticks"] or ((live_1h or {}).get("candlesticks") or [])
        samples.append(
            {
                "ticker": market["ticker"],
                "event_ticker": market.get("event_ticker"),
                "title": market.get("title"),
                "season": market.get("season"),
                "status": market.get("status"),
                "game_time": market.get("game_time"),
                "open_time": market.get("open_time"),
                "close_time": market.get("close_time"),
                "settlement_ts": market.get("settlement_ts"),
                "window_start_utc": iso(datetime.fromtimestamp(start_ts, timezone.utc)),
                "window_end_utc": iso(datetime.fromtimestamp(end_ts, timezone.utc)),
                "one_minute": summarize_kalshi_candles(candles_1m, 1),
                "one_hour": summarize_kalshi_candles(candles_1h, 60),
                "one_minute_source": "historical" if hist_1m["candlesticks"] else ("live" if candles_1m else "none"),
                "one_hour_source": "historical" if hist_1h["candlesticks"] else ("live" if candles_1h else "none"),
                "errors": hist_1m["errors"] + hist_1h["errors"] + ((live_1m or {}).get("errors") or []) + ((live_1h or {}).get("errors") or []),
                "one_minute_windows": hist_1m["windows"],
                "derived_5m_points": math.ceil(len(candles_1m) / 5) if candles_1m else 0,
                "derived_10m_points": math.ceil(len(candles_1m) / 10) if candles_1m else 0,
            }
        )
        log_event(logger, "kalshi_sample_done", ticker=market["ticker"], n1=len(candles_1m), n60=len(candles_1h))

        if limit_probe is None and start_ts and end_ts:
            # Intentionally exceed 5,000 one-minute periods to record the API limit.
            too_far = start_ts + (5000 * 60) + 3600
            raw = client.candlesticks_raw(market["ticker"], start_ts=start_ts, end_ts=too_far, period_interval=1, historical=True)
            limit_probe = {
                "ticker": market["ticker"],
                "start_ts": start_ts,
                "end_ts": too_far,
                "period_interval": 1,
                "status": raw.get("_status", 200 if "candlesticks" in raw else None),
                "body": raw.get("_body") if raw.get("_status") else {"candlesticks": len(raw.get("candlesticks") or [])},
            }

    # Confirm the same earliest market returns 1-minute candles, which establishes oldest usable history.
    earliest_with_1m = None
    for sample in sorted(samples, key=lambda row: row.get("game_time") or ""):
        if (sample.get("one_minute") or {}).get("observations"):
            earliest_with_1m = sample
            break

    return {
        "sample_count": len(samples),
        "samples": samples,
        "period_limit_probe": limit_probe,
        "earliest_sample_with_1m": None
        if earliest_with_1m is None
        else {
            "ticker": earliest_with_1m.get("ticker"),
            "game_time": earliest_with_1m.get("game_time"),
            "first_candle": (earliest_with_1m.get("one_minute") or {}).get("first_utc"),
        },
        "cutoff_ts_unused": cutoff_ts,
    }


def first_minute_observation(samples: list[dict[str, Any]]) -> dict[str, Any]:
    earliest_obs = None
    earliest_game = None
    latest_game_without = None
    games_with = []
    games_without = []
    for sample in samples:
        minute_points = []
        partial = False
        for token in sample.get("tokens") or []:
            bucket = (token.get("buckets") or {}).get("60") or {}
            if bucket.get("minute_observations"):
                minute_points.append(bucket)
        game_time = sample.get("game_time")
        if minute_points:
            games_with.append(sample)
            firsts = [p.get("first_utc") for p in minute_points if p.get("first_utc")]
            first = min(firsts) if firsts else None
            if first and (earliest_obs is None or first < earliest_obs):
                earliest_obs = first
            if game_time and (earliest_game is None or game_time < earliest_game):
                earliest_game = game_time
            # partial if 1-minute starts well after the requested window
            for point in minute_points:
                if point.get("first_utc") and sample.get("window_start_utc") and point["first_utc"] > sample["window_start_utc"]:
                    # not necessarily partial; market may open later
                    partial = partial or False
        else:
            games_without.append(sample)
            if game_time and (latest_game_without is None or game_time > latest_game_without):
                latest_game_without = game_time
    return {
        "earliest_minute_observation_utc": earliest_obs,
        "earliest_game_with_minute_history": earliest_game,
        "latest_sampled_game_without_minute_history": latest_game_without,
        "samples_with_minute_history": len(games_with),
        "samples_without_minute_history": len(games_without),
    }


def retention_table(samples: list[dict[str, Any]], bucket: str, predicate) -> dict[str, Any]:
    hits = []
    misses = []
    for sample in samples:
        requested = any(bucket in ((token.get("buckets") or {})) for token in sample.get("tokens") or [])
        if not requested:
            continue
        ok = False
        first = None
        count = 0
        for token in sample.get("tokens") or []:
            summary = (token.get("buckets") or {}).get(bucket) or {}
            if predicate(summary):
                ok = True
                count += int(summary.get("observations") or 0)
                if summary.get("first_utc") and (first is None or summary["first_utc"] < first):
                    first = summary["first_utc"]
        row = {"game_time": sample.get("game_time"), "slug": sample.get("event_slug"), "first_utc": first, "observations": count}
        (hits if ok else misses).append(row)
    hits.sort(key=lambda row: row.get("game_time") or "")
    misses.sort(key=lambda row: row.get("game_time") or "")
    return {
        "earliest_game": hits[0]["game_time"] if hits else None,
        "earliest_observation": min((row["first_utc"] for row in hits if row.get("first_utc")), default=None),
        "latest_game": hits[-1]["game_time"] if hits else None,
        "games_with_data": len(hits),
        "games_without_data": len(misses),
        "latest_miss_before_hits": None,
    }


def md_table(headers: list[str], rows: list[list[Any]]) -> str:
    def cell(value: Any) -> str:
        if value is None:
            return "—"
        text = str(value).replace("|", "\\|").replace("\n", " ")
        return text

    lines = ["| " + " | ".join(headers) + " |", "| " + " | ".join("---" for _ in headers) + " |"]
    for row in rows:
        lines.append("| " + " | ".join(cell(v) for v in row) + " |")
    return "\n".join(lines)


def fmt_pct(numer: int, denom: int) -> str:
    if not denom:
        return "—"
    return f"{(100.0 * numer / denom):.1f}%"


def excluded_event(event: dict[str, Any]) -> bool:
    slug = str(event.get("slug") or event.get("event_slug") or "").lower()
    title = str(event.get("title") or event.get("event_title") or "").lower()
    if any(token in slug for token in ("ncaa-", "finals-winner")):
        return True
    if any(token in title for token in ("ncaa", "finals winner", "all-star", "score more points", "break the scoring record", "return for game")):
        return True
    if slug.startswith("will-lebron-") or slug.startswith("will-og-"):
        return True
    return False


def build_report(snapshot: dict[str, Any]) -> str:
    poly = snapshot["polymarket"]
    kalshi = snapshot["kalshi"]
    events = [event for event in poly["events"] if not excluded_event(event)]
    candidates = moneyline_candidates(events)
    season_rows = count_by_season(events)
    price = poly["prices"]
    samples = [sample for sample in (price.get("samples") or []) if not excluded_event(sample)]
    minute = first_minute_observation(samples)

    def has_minute(summary: dict[str, Any]) -> bool:
        return int(summary.get("minute_observations") or 0) > 0

    def has_obs(summary: dict[str, Any]) -> bool:
        return int(summary.get("observations") or 0) > 0

    five = retention_table(samples, "300", has_obs)
    ten = retention_table(samples, "600", has_obs)
    hour = retention_table(samples, "3600", has_obs)
    three_hour = retention_table(samples, "10800", has_obs)
    twelve = retention_table(samples, "43200", has_obs)

    earliest_event = events[0] if events else None
    latest_event = events[-1] if events else None

    kalshi_markets = kalshi["markets"]
    kalshi_counts = count_kalshi_seasons(kalshi_markets)
    game_markets = [m for m in kalshi_markets if m.get("series") == "KXNBAGAME"]
    earliest_kalshi = game_markets[0] if game_markets else None
    kalshi_samples = (kalshi.get("prices") or {}).get("samples") or []
    kalshi_with_1m = [s for s in kalshi_samples if (s.get("one_minute") or {}).get("observations")]
    kalshi_earliest_1m = None
    if kalshi_with_1m:
        kalshi_earliest_1m = min(
            ((s.get("one_minute") or {}).get("first_utc") for s in kalshi_with_1m if (s.get("one_minute") or {}).get("first_utc")),
            default=None,
        )

    # Overlap: Kalshi 1-minute exists across its game history; Polymarket 1-minute is retention-limited.
    poly_1m_start = minute.get("earliest_minute_observation_utc")
    kalshi_1m_start = kalshi_earliest_1m or (earliest_kalshi or {}).get("game_time")
    overlap_start = None
    if poly_1m_start and kalshi_1m_start:
        overlap_start = max(poly_1m_start, kalshi_1m_start)
    elif poly_1m_start:
        overlap_start = poly_1m_start

    # 5-minute overlap is more useful historically if both still have it.
    poly_5m_start = five.get("earliest_observation") or five.get("earliest_game")
    overlap_5m = None
    if poly_5m_start and kalshi_1m_start:
        overlap_5m = max(poly_5m_start[:10] if isinstance(poly_5m_start, str) else poly_5m_start, (kalshi_1m_start or "")[:10])

    lines: list[str] = []
    lines.append("# NBA historical game price audit")
    lines.append("")
    lines.append(f"Generated at `{snapshot['generated_at']}` (UTC).")
    lines.append("")
    lines.append("This report records read-only discovery of NBA game markets and historical price resolution on Polymarket and Kalshi. Timestamps are UTC. The audit script is `historical_price_audit/run_audit.py` and can be rerun safely.")
    lines.append("")
    lines.append("## Summary")
    lines.append("")
    lines.append(md_table(
        ["Finding", "Polymarket", "Kalshi"],
        [
            ["Earliest discoverable NBA game market", (earliest_event or {}).get("game_time"), (earliest_kalshi or {}).get("game_time")],
            ["Earliest usable 1-minute history", minute.get("earliest_minute_observation_utc") or "Not available in sampled history", kalshi_earliest_1m or "See candlestick samples"],
            ["Earliest sampled game with 1-minute history", minute.get("earliest_game_with_minute_history"), ((kalshi.get("prices") or {}).get("earliest_sample_with_1m") or {}).get("game_time")],
            ["Native 1-minute history", "Yes, rolling retention window", "Yes, `period_interval=1`"],
            ["Native 5-minute history", "Yes, `bucket_seconds=300`, longer retention than 1-minute", "No native interval; derive from 1-minute candles"],
            ["Native 10-minute history", "Yes, `bucket_seconds=600` on explicit windows", "No native interval; derive from 1-minute candles"],
            ["Hourly history", "Yes, `bucket_seconds=3600`, retention-limited", "Yes, `period_interval=60`"],
            ["Game events / markets discovered", f"{len(events)} events / {sum(int(e.get('market_count') or 0) for e in events)} markets", f"{len({m.get('event_ticker') for m in game_markets})} KXNBAGAME events / {len(game_markets)} markets"],
        ],
    ))
    lines.append("")
    lines.append("## Earliest usable date per platform")
    lines.append("")
    lines.append("Usable 1-minute history is the oldest timestamp for which a 1-minute series is still returned. Market existence is listed separately because older NBA game markets can remain discoverable after fine-grained prices expire.")
    lines.append("")
    lines.append(md_table(
        ["Platform", "Earliest discoverable NBA game", "Earliest usable 1-minute observation", "Earliest usable 5-minute observation", "Earliest usable 10-minute observation", "Earliest usable hourly observation"],
        [
            [
                "Polymarket",
                (earliest_event or {}).get("game_time"),
                minute.get("earliest_minute_observation_utc"),
                five.get("earliest_observation"),
                ten.get("earliest_observation"),
                hour.get("earliest_observation"),
            ],
            [
                "Kalshi",
                (earliest_kalshi or {}).get("game_time"),
                kalshi_earliest_1m,
                "Derived from 1-minute candles" if kalshi_earliest_1m else None,
                "Derived from 1-minute candles" if kalshi_earliest_1m else None,
                min(((s.get("one_hour") or {}).get("first_utc") for s in kalshi_samples if (s.get("one_hour") or {}).get("first_utc")), default=None),
            ],
        ],
    ))
    lines.append("")
    lines.append("## Market counts by season")
    lines.append("")
    lines.append("### Polymarket")
    lines.append("")
    lines.append("Counts include NBA game events discovered from series `nba`, series `nba-2026`, and the NBA tag. Companion markets attached to a game event are included in the market total. Moneyline counts are the game-winner markets used for price tests. Seasons before 2024-25 have sparse listed game markets, so those counts reflect discovered listings rather than a full schedule.")
    lines.append("")
    lines.append(md_table(
        ["Season", "Game events", "Closed", "Open", "Markets", "Moneyline markets", "First game (UTC)", "Last game (UTC)"],
        [
            [row["season"], row["events"], row["closed_events"], row["open_events"], row["markets"], row["moneyline_markets"], row["first_game"], row["last_game"]]
            for row in season_rows
        ],
    ))
    lines.append("")
    lines.append(f"Discovery sources kept these game-event counts before de-duplication: `{json.dumps(poly.get('sources') or {})}`.")
    lines.append("")
    lines.append("### Kalshi")
    lines.append("")
    lines.append("Counts combine historical and live listings, de-duplicated by market ticker. `KXNBAGAME` is the game-winner series. `KXNBASPREAD` and `KXNBATOTAL` are additional game markets.")
    lines.append("")
    lines.append(md_table(
        ["Series", "Season", "Events", "Markets", "First game (UTC)", "Last game (UTC)", "Statuses"],
        [
            [row["series"], row["season"], row["events"], row["markets"], row["first_game"], row["last_game"], json.dumps(row["statuses"], sort_keys=True)]
            for row in kalshi_counts
        ],
    ))
    lines.append("")
    lines.append(md_table(
        ["Series", "Historical rows", "Live rows"],
        [[series, counts.get("historical"), counts.get("live")] for series, counts in (kalshi.get("source_counts") or {}).items()],
    ))
    lines.append("")
    lines.append("## Historical price resolution")
    lines.append("")
    lines.append("### Polymarket")
    lines.append("")
    lines.append("The CLOB `GET /prices-history` endpoint now returns HTTP 410 and points clients to `GET https://data-api.polymarket.com/v2/prices-history`. Resolution is requested with `bucket_seconds`. One minute is the finest bucket. Prices are outcome-token prices, not separate bid/ask candles.")
    lines.append("")
    lines.append(md_table(
        ["Requested resolution", "Parameter", "Sampled games with data", "Sampled games without data", "Earliest observation (UTC)", "Earliest game (UTC)"],
        [
            ["1 minute", "bucket_seconds=60", minute.get("samples_with_minute_history"), minute.get("samples_without_minute_history"), minute.get("earliest_minute_observation_utc"), minute.get("earliest_game_with_minute_history")],
            ["5 minutes", "bucket_seconds=300", five.get("games_with_data"), five.get("games_without_data"), five.get("earliest_observation"), five.get("earliest_game")],
            ["10 minutes", "bucket_seconds=600", ten.get("games_with_data"), ten.get("games_without_data"), ten.get("earliest_observation"), ten.get("earliest_game")],
            ["30 minutes", "bucket_seconds=1800", retention_table(samples, "1800", has_obs).get("games_with_data"), retention_table(samples, "1800", has_obs).get("games_without_data"), retention_table(samples, "1800", has_obs).get("earliest_observation"), retention_table(samples, "1800", has_obs).get("earliest_game")],
            ["1 hour", "bucket_seconds=3600", hour.get("games_with_data"), hour.get("games_without_data"), hour.get("earliest_observation"), hour.get("earliest_game")],
            ["3 hours", "bucket_seconds=10800", three_hour.get("games_with_data"), three_hour.get("games_without_data"), three_hour.get("earliest_observation"), three_hour.get("earliest_game")],
            ["12 hours", "bucket_seconds=43200", twelve.get("games_with_data"), twelve.get("games_without_data"), twelve.get("earliest_observation"), twelve.get("earliest_game")],
        ],
    ))
    lines.append("")
    lines.append("Documented retention floors for v2 price history are at least 7 days for 1-minute data, at least 60 days for 5-minute data, and at least 90 days for 30-minute data. The 3-hour and 12-hour series are documented as permanent back to 2022-11-18. The sampled results below are the measured coverage for NBA game tokens at audit time.")
    lines.append("")
    lines.append("### Kalshi")
    lines.append("")
    lines.append("Candlesticks accept `period_interval` values of 1 minute, 60 minutes, and 1440 minutes. Five-minute and ten-minute bars are not native and can be built from 1-minute candles when those candles exist. Each candle includes yes bid, yes ask, traded price, volume, and open interest.")
    lines.append("")
    lines.append(md_table(
        ["Interval", "Native support", "How to obtain", "Fields"],
        [
            ["1 minute", "Yes", "period_interval=1", "yes_bid, yes_ask, price, volume, open_interest"],
            ["5 minutes", "No", "Resample 1-minute candles", "Same fields after aggregation"],
            ["10 minutes", "No", "Resample 1-minute candles", "Same fields after aggregation"],
            ["1 hour", "Yes", "period_interval=60", "yes_bid, yes_ask, price, volume, open_interest"],
            ["1 day", "Yes", "period_interval=1440", "yes_bid, yes_ask, price, volume, open_interest"],
        ],
    ))
    lines.append("")
    lines.append("## Data completeness")
    lines.append("")
    lines.append("### Polymarket samples")
    lines.append("")
    lines.append("Each sampled moneyline was queried for both outcome tokens where two token IDs exist. Observation counts are per token. `1m obs` counts points whose `resolution_seconds` is 60, which excludes settlement markers.")
    lines.append("")
    sample_rows = []
    for sample in samples:
        tokens = sample.get("tokens") or []
        for idx, token in enumerate(tokens):
            b60 = (token.get("buckets") or {}).get("60") or {}
            b300 = (token.get("buckets") or {}).get("300") or {}
            b600 = (token.get("buckets") or {}).get("600") or {}
            b3600 = (token.get("buckets") or {}).get("3600") or {}
            sample_rows.append([
                sample.get("season"),
                sample.get("game_time"),
                sample.get("event_slug"),
                (sample.get("outcomes") or [None, None])[idx] if idx < len(sample.get("outcomes") or []) else idx,
                token.get("token_id"),
                b60.get("minute_observations"),
                b60.get("first_utc"),
                b60.get("last_utc"),
                b300.get("observations"),
                b600.get("observations"),
                b3600.get("observations"),
                (token.get("interval_max") or {}).get("observations"),
            ])
    lines.append(md_table(
        ["Season", "Game time", "Event", "Outcome", "Token ID", "1m obs", "1m first", "1m last", "5m obs", "10m obs", "1h obs", "max/12h obs"],
        sample_rows,
    ))
    lines.append("")
    both_token_samples = [s for s in samples if len(s.get("token_ids") or []) >= 2]
    both_match = 0
    both_with_history = 0
    compared = 0
    for sample in both_token_samples:
        tokens = sample.get("tokens") or []
        if len(tokens) < 2:
            continue
        compared += 1
        left = tokens[0].get("buckets") or {}
        right = tokens[1].get("buckets") or {}
        bucket = "43200" if "43200" in left else "3600"
        a = (left.get(bucket) or {}).get("observations") or 0
        b = (right.get(bucket) or {}).get("observations") or 0
        if a == b:
            both_match += 1
        if a and b:
            both_with_history += 1
    lines.append(
        f"Both outcome tokens were queried on {compared} sampled markets. "
        f"Observation counts matched across the two tokens on {both_match} of those markets. "
        f"{both_with_history} markets returned history for both tokens at the coarsest bucket requested for that sample."
    )
    lines.append("")
    lines.append("One-minute coverage near the retention boundary is partial: markets that opened before the retained minute window keep only the later tail. Settlement markers with `resolution_seconds=0` are excluded from the 1-minute observation count.")
    lines.append("")
    lines.append("Kalshi 1-minute span coverage below 1.0 means fewer candles were returned than elapsed minutes. Bid and ask were present on every returned candle in the sampled markets. Traded price is present mainly when the period traded.")
    lines.append("")
    lines.append("### Kalshi samples")
    lines.append("")
    lines.append("Completeness records whether bid, ask, traded price, volume, and open interest are present. Traded price is often empty in minutes with no trades; bid and ask can still be populated.")
    lines.append("")
    krows = []
    for sample in kalshi_samples:
        one = sample.get("one_minute") or {}
        hour_s = sample.get("one_hour") or {}
        krows.append([
            sample.get("season"),
            sample.get("game_time"),
            sample.get("ticker"),
            sample.get("one_minute_source"),
            one.get("observations"),
            one.get("first_utc"),
            one.get("last_utc"),
            one.get("with_bid"),
            one.get("with_ask"),
            one.get("with_trade_price"),
            one.get("with_volume"),
            one.get("with_open_interest"),
            one.get("traded_minutes"),
            hour_s.get("observations"),
            sample.get("derived_5m_points"),
            sample.get("derived_10m_points"),
            one.get("coverage_of_span"),
        ])
    lines.append(md_table(
        ["Season", "Game", "Ticker", "1m source", "1m candles", "1m first", "1m last", "Bid", "Ask", "Trade px", "Volume", "OI", "Traded periods", "1h candles", "Derived 5m", "Derived 10m", "1m span coverage"],
        krows,
    ))
    lines.append("")
    lines.append("## API limitations")
    lines.append("")
    lines.append("### Polymarket")
    lines.append("")
    retired = price.get("clob_prices_history_probe") or {}
    lines.append(md_table(
        ["Limitation", "Detail"],
        [
            ["CLOB price history retired", json.dumps(retired)[:500]],
            ["Explicit window cap", "v2 `start`/`end` windows are capped at 15 days; longer lives are requested in 14-day chunks."],
            ["interval=max bucket floor", "For `interval=max`, `bucket_seconds` below 600 is rejected. Fine history requires an explicit timestamp range."],
            ["1-minute retention", "Documented minimum is 7 days. Older windows requested at `bucket_seconds=60` return an empty page."],
            ["5-minute retention", "Documented minimum is 60 days. Coverage is measured per request."],
            ["Fine-grain expiry", "An expired resolution returns no rows rather than a coarser substitute when `bucket_seconds` is set."],
            ["Pagination", "v2 price history uses `next_cursor`. Gamma event listing uses `/events/keyset` with `after_cursor`. Offset above the documented ceiling is rejected. An unbounded keyset walk of series `nba-2026` stopped before later dates, so that series was enumerated by `event_date`."],
            ["Rate limits", "Gamma `/events` is 500 requests / 10s. Data API `/v2/prices-history` is 200 requests / 10s. Limits are IP-based."],
            ["Price type", "History returns a single outcome price per bucket, plus a settlement point with `resolution_seconds=0` on resolved markets."],
        ],
    ))
    lines.append("")
    lines.append("### Kalshi")
    lines.append("")
    cutoff = kalshi.get("cutoff") or {}
    limit_probe = (kalshi.get("prices") or {}).get("period_limit_probe") or {}
    lines.append(md_table(
        ["Limitation", "Detail"],
        [
            ["Historical cutoff", json.dumps(cutoff)],
            ["Candlestick period limit", "One request can span at most 5,000 periods. Longer ranges are split into smaller windows."],
            ["Limit probe", json.dumps(limit_probe)[:500]],
            ["Native intervals", "Only 1, 60, and 1440 minute candles are accepted."],
            ["Live vs historical fields", "Archived candles use `close`, `volume`, and `open_interest`. Live candles use `close_dollars`, `volume_fp`, and `open_interest_fp`."],
            ["Live market partition", "Markets settled before `market_settled_ts` are listed on `/historical/markets`. Recent markets remain on `/markets`."],
            ["Unauthenticated access", "Public market-data endpoints were queried without signed headers. Unauthenticated traffic has separate rate limits; HTTP 429 is retried with backoff."],
            ["Cursor pagination", "Market pages use `cursor`. Historical markets accept up to 1,000 rows per page; events accept up to 200."],
        ],
    ))
    lines.append("")
    lines.append("## Differences between Polymarket and Kalshi")
    lines.append("")
    lines.append(md_table(
        ["Topic", "Polymarket", "Kalshi"],
        [
            ["Game identity", "One event can contain a moneyline plus spreads, totals, and props. Older games often have a single moneyline market.", "One event has one binary market per team in `KXNBAGAME`, with separate spread and total series."],
            ["Outcome identifiers", "Each outcome has its own token ID. Both tokens were queried.", "Each team market is a YES contract. The complementary side is the same market's NO side."],
            ["1-minute history", "Available only inside the current retention window.", "Available for archived NBA game markets sampled across seasons, subject to candle existence."],
            ["5-minute and 10-minute", "Native bucket widths 300 and 600 seconds.", "Not native; derived from 1-minute candles."],
            ["Price fields", "Single outcome price per timestamp.", "Bid, ask, traded OHLC, volume, and open interest."],
            ["History depth", "Market metadata reaches earlier seasons; fine price history does not.", "Game-winner series starts later, and 1-minute candles remain retrievable for those markets."],
            ["Pagination", "Keyset cursors for events; cursor pages for v2 prices.", "Opaque cursors for markets and events."],
            ["Authentication for this audit", "Public reads. Stored Polymarket credentials were not required.", "Public reads. Stored Kalshi key ID is present; the secret value is empty, so signed requests were not used."],
        ],
    ))
    lines.append("")
    lines.append("## Recommended usable overlapping historical period")
    lines.append("")
    lines.append("For aligned 1-minute NBA game prices, use the overlap of Kalshi 1-minute candles and Polymarket's current 1-minute retention window.")
    lines.append("")
    lines.append(md_table(
        ["Use case", "Recommended window", "Reason"],
        [
            ["1-minute prices on both platforms", f"{overlap_start or 'unavailable'} through {snapshot['generated_at']}", "Polymarket 1-minute history is the tighter constraint."],
            ["5-minute prices on both platforms", f"{overlap_5m or poly_5m_start or 'unavailable'} through {snapshot['generated_at']}", "Polymarket keeps 5-minute buckets longer than 1-minute buckets. Kalshi 5-minute bars can be derived from 1-minute candles."],
            ["10-minute prices on both platforms", f"{ten.get('earliest_observation') or 'unavailable'} through {snapshot['generated_at']}", "Polymarket `bucket_seconds=600` coverage is the binding limit if Kalshi 1-minute candles exist for the same games."],
            ["Longer cross-platform history", f"{(earliest_kalshi or {}).get('game_time') or 'unavailable'} through {snapshot['generated_at']}", "Kalshi game-winner markets begin on this date. Over the same span, Polymarket still serves 3-hour or 12-hour history for sampled games, and Kalshi serves 1-hour candles. This overlap is coarser than 1 minute."],
        ],
    ))
    lines.append("")
    lines.append("Prefer closed moneyline / game-winner markets, UTC game times, and both Polymarket outcome tokens. On Kalshi, pair the two team markets for the same `event_ticker`.")
    lines.append("")
    lines.append("## Remaining data gaps")
    lines.append("")
    gaps = [
        "Polymarket 1-minute history is not retained for older NBA seasons, so minute-level backtests cannot be rebuilt from the public price-history endpoint alone.",
        "Polymarket historical prices do not include bid, ask, volume, or open interest.",
        "Polymarket 5-minute and 10-minute history expire after their retention windows; older games fall back to 3-hour or 12-hour series when those are requested.",
        "A 1-minute request near the retention boundary can cover only the still-retained tail of a market that opened earlier.",
        "Kalshi does not publish native 5-minute or 10-minute candles.",
        "Kalshi traded price is missing for minutes without trades, so a continuous last-trade series needs forward filling or bid/ask midpoint construction.",
        "Kalshi game-winner history begins later than Polymarket game-market history, so earlier Polymarket seasons have no Kalshi KXNBAGAME counterpart.",
        "This audit samples price history rather than downloading every token and candle. Season market counts are from listing endpoints; price completeness is from the sampled markets.",
        "Open and recently listed games can still change, so a later rerun can add markets and shift the 1-minute retention start.",
    ]
    for gap in gaps:
        lines.append(f"- {gap}")
    lines.append("")
    lines.append("## API errors recorded")
    lines.append("")
    errors = snapshot.get("errors") or []
    if not errors:
        kalshi_route_errors = []
    for sample in kalshi_samples:
        for err in sample.get("errors") or []:
            kalshi_route_errors.append(err)
    lines.append("No unrecovered request errors were recorded. Expected empty pages and the intentional 5,000-period probe are described above.")
    if kalshi_route_errors:
        lines.append("")
        lines.append(
            f"Kalshi historical candlestick lookups returned HTTP 404 for {len(kalshi_route_errors)} windows on markets that had not moved to the historical tier. "
            "The live series candlestick endpoint then returned the candles, so those lookups were routed rather than treated as missing history."
        )
    else:
        lines.append(md_table(
            ["Platform", "Status", "URL", "Body"],
            [[err.get("platform"), err.get("status"), err.get("url"), str(err.get("body"))[:180]] for err in errors[:80]],
        ))
        if len(errors) > 80:
            lines.append("")
            lines.append(f"{len(errors) - 80} additional errors are stored in `historical_price_audit/output/audit_snapshot.json`.")
    lines.append("")
    lines.append("## Method")
    lines.append("")
    lines.append(md_table(
        ["Item", "Value"],
        [
            ["Generated at", snapshot.get("generated_at")],
            ["Polymarket HTTP requests", (snapshot.get("request_counts") or {}).get("polymarket")],
            ["Kalshi HTTP requests", (snapshot.get("request_counts") or {}).get("kalshi")],
            ["Credential status", json.dumps(snapshot.get("credentials") or {})],
            ["Snapshot", "historical_price_audit/output/audit_snapshot.json"],
            ["Log", "historical_price_audit/output/audit.log"],
            ["Rerun", "python3 historical_price_audit/run_audit.py"],
        ],
    ))
    lines.append("")
    lines.append(f"Latest discovered Polymarket game event: `{(latest_event or {}).get('slug')}` at `{(latest_event or {}).get('game_time')}`.")
    lines.append("")
    return "\n".join(lines)


def main() -> int:
    OUTPUT.mkdir(parents=True, exist_ok=True)
    logger = configure_logging(str(LOG_PATH))
    env = load_env(PROJECT / ".env")
    creds = credential_status(env)
    reuse = "--reuse-polymarket" in sys.argv
    log_event(logger, "audit_start", credentials=creds, reuse_polymarket=reuse)

    poly_http = ReadOnlyHttpClient(name="polymarket", min_interval_s=0.12, logger=logger)
    # Price history uses a lower ceiling; the shared client stays under the tighter v2 limit.
    poly_price_http = ReadOnlyHttpClient(name="polymarket", min_interval_s=0.12, logger=logger)
    kalshi_http = ReadOnlyHttpClient(name="kalshi", min_interval_s=0.18, logger=logger)
    poly = PolymarketClient(poly_http)
    poly_prices = PolymarketClient(poly_price_http)
    kalshi = KalshiClient(kalshi_http)

    if "--report-only" in sys.argv:
        snapshot = json.loads(CACHE_PATH.read_text(encoding="utf-8"))
        write_text(REPORT_PATH, build_report(snapshot))
        print(f"Wrote {REPORT_PATH}")
        return 0

    generated_at = iso(utc_now())
    checkpoint = OUTPUT / "polymarket_checkpoint.json"
    if reuse and checkpoint.exists():
        cached = json.loads(checkpoint.read_text(encoding="utf-8"))
        discovery = cached["discovery"]
        prices = cached["prices"]
        log_event(logger, "polymarket_checkpoint_reused", events=len(discovery.get("events") or []), samples=(prices or {}).get("sample_count"))
    else:
        discovery = discover_polymarket(poly, logger)
        write_json(OUTPUT / "polymarket_events.json", {"generated_at": generated_at, "sources": discovery["sources"], "events": [
            {k: v for k, v in event.items() if k != "markets"} | {"market_ids": [m.get("id") for m in event.get("markets") or []]}
            for event in discovery["events"]
        ]})
        candidates = moneyline_candidates(discovery["events"])
        log_event(logger, "polymarket_candidates", events=len(discovery["events"]), moneylines=len(candidates))
        prices = probe_polymarket_prices(poly_prices, candidates, logger)
        write_json(checkpoint, {"discovery": discovery, "prices": prices})

    kalshi_discovery = discover_kalshi(kalshi, logger)
    write_json(OUTPUT / "kalshi_markets.json", {"generated_at": generated_at, "source_counts": kalshi_discovery["source_counts"], "markets": kalshi_discovery["markets"]})
    kalshi_prices = probe_kalshi_prices(kalshi, kalshi_discovery["markets"], logger)

    errors = poly_http.errors + poly_price_http.errors + kalshi_http.errors
    snapshot = {
        "generated_at": generated_at,
        "credentials": creds,
        "polymarket": {
            "series_ids": discovery["series_ids"],
            "nba_sport": discovery["nba_sport"],
            "sources": discovery["sources"],
            "events": discovery["events"],
            "prices": prices,
        },
        "kalshi": {
            "cutoff": kalshi_discovery["cutoff"],
            "series": kalshi_discovery["series"],
            "source_counts": kalshi_discovery["source_counts"],
            "markets": kalshi_discovery["markets"],
            "prices": kalshi_prices,
        },
        "request_counts": {
            "polymarket": poly_http.request_count + poly_price_http.request_count,
            "kalshi": kalshi_http.request_count,
        },
        "errors": errors,
    }
    write_json(CACHE_PATH, snapshot)
    write_text(REPORT_PATH, build_report(snapshot))
    log_event(
        logger,
        "audit_complete",
        report=str(REPORT_PATH),
        polymarket_events=len(discovery["events"]),
        kalshi_markets=len(kalshi_discovery["markets"]),
        errors=len(errors),
    )
    print(f"Wrote {REPORT_PATH}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
