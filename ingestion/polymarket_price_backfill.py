"""Backfill fine-grained Polymarket NBA price history before it expires.

Polymarket keeps 1-minute history for about a week and 5-minute history for
about two months, on a rolling window. This job saves both, for every NBA
market (game lines and player props), into local raw Parquet under the lake
root. It is read-only against Polymarket and resumable: each unit of work
(event date, market class, bucket) is written atomically, and a finished unit
is skipped on the next run. Run it daily until the live recorder takes over.

Prices are the platform's price-history series per outcome token. They are not
an order book and carry no depth, so fills simulated on them stay optimistic.

Layout under ``<lake root>/raw/polymarket/nba_price_history/v1/``:

    markets/event_date=YYYY-MM-DD/markets.parquet
    prices/bucket_seconds=<60|300>/market_class=<core|game|prop>/event_date=YYYY-MM-DD/part-000.parquet

Market classes, in fetch order: ``core`` (full-game moneyline, spread, total,
first-half moneyline; both outcome tokens), ``game`` (other game-level lines:
quarters, halves, team totals, exact margin; first token), ``prop`` (player
props; first token).
    manifest.jsonl

``bucket_seconds`` and ``market_class`` are hive partition keys, not file columns.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable, Iterator

import pyarrow as pa
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parent.parent
AUDIT_DIR = ROOT / "historical_price_audit"
for path in (ROOT, AUDIT_DIR):
    if str(path) not in sys.path:
        sys.path.insert(0, str(path))

from http_client import ReadOnlyHttpClient, configure_logging, log_event  # noqa: E402
from polymarket_client import PolymarketClient  # noqa: E402
from query.catalog import lake_storage_root  # noqa: E402

DATASET_VERSION = "v1"
SERIES_SLUG = "nba-2026"
MAX_WINDOW = timedelta(days=14)  # the API rejects start..end spans over 15 days
AFTER_END = timedelta(hours=12)  # settlement prints arrive after the scheduled end
RETENTION_DAYS = {60: 9, 300: 75}  # skip units older than this; the API returns nothing there
CORE_TYPES = frozenset({"moneyline", "spreads", "totals", "first_half_moneyline"})
PLAYER_PROP_TYPES = frozenset({
    "points", "rebounds", "assists", "threes", "steals", "blocks", "turnovers",
    "points_rebounds", "points_assists", "rebounds_assists", "points_rebounds_assists",
    "double_double", "triple_double", "first_basket", "player_props",
})

PRICE_SCHEMA = pa.schema([
    ("event_id", pa.string()),
    ("market_id", pa.string()),
    ("condition_id", pa.string()),
    ("token_id", pa.string()),
    ("outcome_index", pa.int8()),
    ("outcome", pa.string()),
    ("sports_market_type", pa.string()),
    ("timestamp_utc", pa.timestamp("s", tz="UTC")),
    ("price", pa.float64()),
    ("resolution_seconds", pa.int32()),
    ("fetched_at_utc", pa.timestamp("s", tz="UTC")),
])

MARKET_SCHEMA = pa.schema([
    ("event_id", pa.string()),
    ("event_slug", pa.string()),
    ("event_title", pa.string()),
    ("event_date", pa.string()),
    ("market_id", pa.string()),
    ("condition_id", pa.string()),
    ("question", pa.string()),
    ("sports_market_type", pa.string()),
    ("market_class", pa.string()),
    ("line", pa.float64()),
    ("outcomes", pa.list_(pa.string())),
    ("token_ids", pa.list_(pa.string())),
    ("game_start_time", pa.string()),
    ("created_at", pa.string()),
    ("end_date", pa.string()),
    ("closed_time", pa.string()),
    ("closed", pa.bool_()),
    ("raw_json", pa.string()),
    ("fetched_at_utc", pa.timestamp("s", tz="UTC")),
])


@dataclass(frozen=True)
class Market:
    event_id: str
    event_slug: str
    event_title: str
    event_date: str
    market_id: str
    condition_id: str
    question: str
    sports_market_type: str
    line: float | None
    outcomes: tuple[str, ...]
    token_ids: tuple[str, ...]
    game_start_time: str | None
    created_at: str | None
    end_date: str | None
    closed_time: str | None
    closed: bool
    raw_json: str

    @property
    def market_class(self) -> str:
        return market_class(self.sports_market_type)


def market_class(sports_market_type: str | None) -> str:
    kind = sports_market_type or ""
    if kind in CORE_TYPES:
        return "core"
    return "prop" if kind in PLAYER_PROP_TYPES else "game"


def parse_ts(value: str | None) -> datetime | None:
    if not value:
        return None
    text = value.strip().replace(" ", "T", 1)
    if text.endswith("+00"):
        text += ":00"
    text = text.replace("Z", "+00:00")
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def _json_list(value: Any) -> tuple[str, ...]:
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except json.JSONDecodeError:
            return ()
    return tuple(str(v) for v in value) if isinstance(value, list) else ()


def markets_from_event(event: dict[str, Any], event_date: str) -> list[Market]:
    rows = []
    for raw in event.get("markets") or []:
        outcomes, tokens = _json_list(raw.get("outcomes")), _json_list(raw.get("clobTokenIds"))
        if not tokens or len(tokens) != len(outcomes):
            continue
        line = raw.get("line")
        rows.append(Market(
            event_id=str(event.get("id")), event_slug=str(event.get("slug") or ""),
            event_title=str(event.get("title") or ""), event_date=event_date,
            market_id=str(raw.get("id")), condition_id=str(raw.get("conditionId") or ""),
            question=str(raw.get("question") or ""), sports_market_type=str(raw.get("sportsMarketType") or ""),
            line=float(line) if isinstance(line, (int, float)) else None,
            outcomes=outcomes, token_ids=tokens, game_start_time=raw.get("gameStartTime"),
            created_at=raw.get("createdAt") or raw.get("startDate"), end_date=raw.get("endDate"),
            closed_time=raw.get("closedTime"), closed=bool(raw.get("closed")),
            raw_json=json.dumps(raw, sort_keys=True, default=str),
        ))
    return rows


def fetch_windows(market: Market, bucket_seconds: int, now: datetime) -> list[tuple[int, int]]:
    """[start, end) epoch windows no longer than the API limit, clipped to retention."""

    start = parse_ts(market.created_at)
    end_candidates = [t for t in (parse_ts(market.closed_time), parse_ts(market.end_date)) if t]
    if start is None or not end_candidates:
        return []
    end = min(max(end_candidates) + AFTER_END, now)
    floor = now - timedelta(days=RETENTION_DAYS[bucket_seconds])
    start = max(start, floor)
    windows = []
    while start < end:
        stop = min(start + MAX_WINDOW, end)
        windows.append((int(start.timestamp()), int(stop.timestamp())))
        start = stop
    return windows


def tokens_to_fetch(market: Market) -> list[int]:
    """Both outcomes for core lines; the first outcome only for everything else.

    Non-core markets outnumber core lines about twenty to one. Their second token
    is near the complement and is skipped to keep the backfill inside the window.
    """

    return list(range(len(market.token_ids))) if market.market_class == "core" else [0]


def is_finished(market: Market, now: datetime) -> bool:
    end = parse_ts(market.closed_time) or parse_ts(market.end_date)
    return market.closed or (end is not None and end + AFTER_END < now)


class Backfill:
    def __init__(self, root: Path, client: PolymarketClient, logger: logging.Logger) -> None:
        self.root = root
        self.client = client
        self.logger = logger
        self.root.mkdir(parents=True, exist_ok=True)

    def unit_path(self, bucket: int, cls: str, event_date: str) -> Path:
        return (self.root / "prices" / f"bucket_seconds={bucket}" / f"market_class={cls}"
                / f"event_date={event_date}" / "part-000.parquet")

    def markets_path(self, event_date: str) -> Path:
        return self.root / "markets" / f"event_date={event_date}" / "markets.parquet"

    def discover(self, series_id: str, day: date, now: datetime) -> list[Market]:
        events = self.client.list_events_keyset(
            {"series_id": series_id, "closed": "any", "event_date": day.isoformat()}, limit=50)
        markets = [m for e in events for m in markets_from_event(e, day.isoformat())]
        finished = [m for m in markets if is_finished(m, now)]
        if finished and all(is_finished(m, now) for m in markets):
            _write_atomic(self.markets_path(day.isoformat()), _markets_table(finished, now))
        return finished

    def run_unit(self, markets: list[Market], bucket: int, cls: str, event_date: str, now: datetime) -> dict[str, Any]:
        rows: list[dict[str, Any]] = []
        requests = errors = 0
        for market in (m for m in markets if m.market_class == cls):
            for index in tokens_to_fetch(market):
                for start, end in fetch_windows(market, bucket, now):
                    result = self.client.prices_history(market.token_ids[index], start=start, end=end, bucket_seconds=bucket)
                    requests += 1
                    if result.get("error"):
                        errors += 1
                        log_event(self.logger, "price_history_error", market_id=market.market_id,
                                  status=result.get("status"), error=str(result.get("error"))[:200])
                        continue
                    for point in result.get("data") or []:
                        rows.append({
                            "event_id": market.event_id, "market_id": market.market_id,
                            "condition_id": market.condition_id, "token_id": market.token_ids[index],
                            "outcome_index": index, "outcome": market.outcomes[index],
                            "sports_market_type": market.sports_market_type,
                            "timestamp_utc": datetime.fromtimestamp(int(point["timestamp"]), timezone.utc),
                            "price": float(point["price"]), "resolution_seconds": int(point.get("resolution_seconds") or 0),
                            "fetched_at_utc": now,
                        })
        unique = {(r["token_id"], r["timestamp_utc"], r["resolution_seconds"]): r for r in rows}
        table = pa.Table.from_pylist(sorted(unique.values(), key=lambda r: (r["market_id"], r["outcome_index"], r["timestamp_utc"])),
                                     schema=PRICE_SCHEMA)
        summary = {"event_date": event_date, "bucket_seconds": bucket, "market_class": cls, "rows": table.num_rows,
                   "markets": sum(1 for m in markets if m.market_class == cls), "requests": requests, "errors": errors,
                   "fetched_at_utc": now.isoformat()}
        if errors:
            summary["status"] = "incomplete_retry_next_run"
        elif summary["markets"] == 0:
            # An empty day and a discovery hiccup look the same; retrying costs one request.
            summary["status"] = "no_markets_retry_next_run"
        else:
            _write_atomic(self.unit_path(bucket, cls, event_date), table)
            summary["status"] = "complete"
        with (self.root / "manifest.jsonl").open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(summary) + "\n")
        log_event(self.logger, "unit_done", **summary)
        return summary


def _markets_table(markets: list[Market], now: datetime) -> pa.Table:
    return pa.Table.from_pylist([{
        "event_id": m.event_id, "event_slug": m.event_slug, "event_title": m.event_title, "event_date": m.event_date,
        "market_id": m.market_id, "condition_id": m.condition_id, "question": m.question,
        "sports_market_type": m.sports_market_type, "market_class": m.market_class, "line": m.line,
        "outcomes": list(m.outcomes), "token_ids": list(m.token_ids), "game_start_time": m.game_start_time,
        "created_at": m.created_at, "end_date": m.end_date, "closed_time": m.closed_time, "closed": m.closed,
        "raw_json": m.raw_json, "fetched_at_utc": now,
    } for m in markets], schema=MARKET_SCHEMA)


def _write_atomic(path: Path, table: pa.Table) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".parquet.tmp")
    pq.write_table(table, tmp, compression="zstd")
    os.replace(tmp, path)


PRIORITY = ((60, "core"), (300, "core"), (60, "game"), (60, "prop"), (300, "game"), (300, "prop"))


def plan_units(days: Iterable[date], today: date, classes: list[str], buckets: list[int]) -> Iterator[tuple[int, str, date]]:
    """Order work by value and by how soon it expires.

    Core lines first at both resolutions, then 1-minute for the rest (one-week
    retention), then 5-minute for the rest. Within a pair, oldest event date
    first, because it leaves the retention window next.
    """

    ordered = sorted(days)
    for bucket, cls in PRIORITY:
        if bucket not in buckets or cls not in classes:
            continue
        for day in ordered:
            if (today - day).days <= RETENTION_DAYS[bucket]:
                yield bucket, cls, day


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--start", type=date.fromisoformat, default=date(2026, 10, 1), help="first event date (UTC)")
    parser.add_argument("--end", type=date.fromisoformat, default=None, help="last event date, default yesterday")
    parser.add_argument("--classes", default="core,game,prop", help="comma list: core, game, prop")
    parser.add_argument("--buckets", default="60,300", help="comma list of bucket seconds: 60, 300")
    parser.add_argument("--min-interval", type=float, default=0.12, help="seconds between requests")
    parser.add_argument("--root", type=Path, default=None)
    args = parser.parse_args(argv)

    now = datetime.now(timezone.utc).replace(microsecond=0)
    today = now.date()
    end = args.end or (today - timedelta(days=1))
    root = args.root or (lake_storage_root() / "raw" / "polymarket" / "nba_price_history" / DATASET_VERSION)
    root.mkdir(parents=True, exist_ok=True)
    logger = configure_logging(str(root / "backfill.log"))
    client = PolymarketClient(ReadOnlyHttpClient(name="polymarket-backfill", min_interval_s=args.min_interval,
                                                 logger=logger, user_agent="tradelab-ai-price-backfill/1.0"))
    job = Backfill(root, client, logger)
    series = client.series_by_slug(SERIES_SLUG)
    if not series:
        raise SystemExit(f"Series {SERIES_SLUG} not found.")
    series_id = str(series[0]["id"])
    classes = [c.strip() for c in args.classes.split(",") if c.strip()]
    buckets = [int(b) for b in args.buckets.split(",") if b.strip()]
    days = [args.start + timedelta(days=i) for i in range((end - args.start).days + 1)]

    discovered: dict[date, list[Market]] = {}
    totals = {"units": 0, "skipped": 0, "rows": 0, "errors": 0}
    started = time.monotonic()
    for bucket, cls, day in plan_units(days, today, classes, buckets):
        if job.unit_path(bucket, cls, day.isoformat()).exists():
            totals["skipped"] += 1
            continue
        if day not in discovered:
            discovered[day] = job.discover(series_id, day, now)
        summary = job.run_unit(discovered[day], bucket, cls, day.isoformat(), now)
        totals["units"] += 1
        totals["rows"] += summary["rows"]
        totals["errors"] += summary["errors"]
    log_event(logger, "backfill_finished", seconds=round(time.monotonic() - started), requests=client.http.request_count, **totals)
    return 0 if totals["errors"] == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
