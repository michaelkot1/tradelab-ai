"""Backfill Kalshi 1-minute NBA candles for every settled game, spread, and total market.

Kalshi keeps full 1-minute candle history (price, yes bid, yes ask, volume, open
interest) back to the first NBA game markets in April 2025. Settled markets are
served from ``/historical/...`` up to Kalshi's historical cutoff and from the live
``/series/.../markets/...`` endpoints after it; each market is fetched from the
endpoint that listed it. Public, unauthenticated, read-only endpoints: no API key
is used.

Resumable: the unit of work is (series, game date), written atomically, and a
finished unit is skipped on the next run. A unit is written only when every one
of its markets is settled and every request succeeded.

Layout under ``<lake root>/raw/kalshi/nba_candles/v1/``:

    markets/series=<S>/game_date=YYYY-MM-DD/markets.parquet
    candles/period_minutes=1/series=<S>/game_date=YYYY-MM-DD/part-000.parquet
    manifest.jsonl

``series``, ``game_date`` and ``period_minutes`` are hive partition keys, not file
columns. ``game_date`` is the date in the event ticker (the scheduled US game date).

Point-in-time: a candle with ``end_period_utc`` T summarizes (T - 1 min, T] and is
known at T. Kalshi emits no candle for a minute in which nothing changed, so a
missing minute is "no change", not a gap in our fetch; the manifest records
requests and errors per unit for that distinction.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
import sys
import time
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable

import pyarrow as pa
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parent.parent
AUDIT_DIR = ROOT / "historical_price_audit"
for path in (ROOT, AUDIT_DIR):
    if str(path) not in sys.path:
        sys.path.insert(0, str(path))

from http_client import ReadOnlyHttpClient, configure_logging, log_event  # noqa: E402
from kalshi_client import BASE as KALSHI_REST, KalshiClient  # noqa: E402
from query.catalog import lake_storage_root  # noqa: E402

DATASET_VERSION = "v1"
PERIOD_MINUTES = 1
SERIES = ("KXNBAGAME", "KXNBASPREAD", "KXNBATOTAL")  # fetch order: moneyline first
SETTLED = frozenset({"finalized", "settled", "determined"})
AFTER_SETTLE = timedelta(minutes=2)
EVENT_DATE = re.compile(r"-(\d{2})([A-Z]{3})(\d{2})")
MONTHS = {m: i for i, m in enumerate(
    ("JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC"), start=1)}

CANDLE_SCHEMA = pa.schema([
    ("ticker", pa.string()),
    ("event_ticker", pa.string()),
    ("end_period_utc", pa.timestamp("s", tz="UTC")),
    ("price_open", pa.float64()),
    ("price_high", pa.float64()),
    ("price_low", pa.float64()),
    ("price_close", pa.float64()),
    ("price_mean", pa.float64()),
    ("price_previous", pa.float64()),
    ("yes_bid_open", pa.float64()),
    ("yes_bid_high", pa.float64()),
    ("yes_bid_low", pa.float64()),
    ("yes_bid_close", pa.float64()),
    ("yes_ask_open", pa.float64()),
    ("yes_ask_high", pa.float64()),
    ("yes_ask_low", pa.float64()),
    ("yes_ask_close", pa.float64()),
    ("volume", pa.float64()),
    ("open_interest", pa.float64()),
    ("source_endpoint", pa.string()),
    ("fetched_at_utc", pa.timestamp("s", tz="UTC")),
])

MARKET_SCHEMA = pa.schema([
    ("ticker", pa.string()),
    ("event_ticker", pa.string()),
    ("title", pa.string()),
    ("yes_sub_title", pa.string()),
    ("no_sub_title", pa.string()),
    ("status", pa.string()),
    ("result", pa.string()),
    ("open_time", pa.string()),
    ("close_time", pa.string()),
    ("occurrence_datetime", pa.string()),
    ("settlement_ts", pa.string()),
    ("source_endpoint", pa.string()),
    ("raw_json", pa.string()),
    ("fetched_at_utc", pa.timestamp("s", tz="UTC")),
])


class CandleShapeError(ValueError):
    """A candle field was not a dollar string or null; never guess its unit."""


@dataclass(frozen=True)
class Market:
    ticker: str
    event_ticker: str
    series: str
    game_date: date
    status: str
    open_time: datetime | None
    end_time: datetime | None
    source_endpoint: str  # "historical" or "live"
    raw: dict[str, Any]

    @property
    def settled(self) -> bool:
        return self.status in SETTLED


def parse_ts(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def game_date_from_ticker(event_ticker: str) -> date | None:
    match = EVENT_DATE.search(event_ticker)
    if not match or match.group(2) not in MONTHS:
        return None
    year, month, day = 2000 + int(match.group(1)), MONTHS[match.group(2)], int(match.group(3))
    try:
        return date(year, month, day)
    except ValueError:
        return None


def parse_market(raw: dict[str, Any], series: str, source_endpoint: str) -> Market | None:
    event_ticker = str(raw.get("event_ticker") or "")
    game_date = game_date_from_ticker(event_ticker)
    if not raw.get("ticker") or game_date is None:
        return None
    end = parse_ts(raw.get("settlement_ts")) or parse_ts(raw.get("close_time"))
    return Market(
        ticker=str(raw["ticker"]), event_ticker=event_ticker, series=series, game_date=game_date,
        status=str(raw.get("status") or ""), open_time=parse_ts(raw.get("open_time")) or parse_ts(raw.get("created_time")),
        end_time=end, source_endpoint=source_endpoint, raw=raw,
    )


def merge_listings(series: str, historical: list[dict[str, Any]], live: list[dict[str, Any]]) -> list[Market]:
    """One market per ticker. The historical listing wins: it is the endpoint that serves its candles."""

    found: dict[str, Market] = {}
    for source, rows in (("live", live), ("historical", historical)):
        for raw in rows:
            market = parse_market(raw, series, source)
            if market is not None:
                found[market.ticker] = market
    return sorted(found.values(), key=lambda m: (m.game_date, m.ticker))


def fetch_range(market: Market) -> tuple[int, int] | None:
    if market.open_time is None or market.end_time is None or market.end_time <= market.open_time:
        return None
    return int(market.open_time.timestamp()), int((market.end_time + AFTER_SETTLE).timestamp())


def _dollars(value: Any) -> float | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise CandleShapeError(f"expected a dollar string, got {type(value).__name__}")
    return float(value)


def candle_row(market: Market, candle: dict[str, Any], now: datetime) -> dict[str, Any]:
    price = candle.get("price") or {}
    bid = candle.get("yes_bid") or {}
    ask = candle.get("yes_ask") or {}
    row: dict[str, Any] = {
        "ticker": market.ticker, "event_ticker": market.event_ticker,
        "end_period_utc": datetime.fromtimestamp(int(candle["end_period_ts"]), timezone.utc),
        "volume": _dollars(candle.get("volume")), "open_interest": _dollars(candle.get("open_interest")),
        "source_endpoint": market.source_endpoint, "fetched_at_utc": now,
    }
    for key in ("open", "high", "low", "close", "mean", "previous"):
        row[f"price_{key}"] = _dollars(price.get(key))
    for prefix, block in (("yes_bid", bid), ("yes_ask", ask)):
        for key in ("open", "high", "low", "close"):
            row[f"{prefix}_{key}"] = _dollars(block.get(key))
    return row


def _markets_table(markets: list[Market], now: datetime) -> pa.Table:
    return pa.Table.from_pylist([{
        "ticker": m.ticker, "event_ticker": m.event_ticker, "title": m.raw.get("title"),
        "yes_sub_title": m.raw.get("yes_sub_title"), "no_sub_title": m.raw.get("no_sub_title"),
        "status": m.status, "result": m.raw.get("result"), "open_time": m.raw.get("open_time"),
        "close_time": m.raw.get("close_time"), "occurrence_datetime": m.raw.get("occurrence_datetime"),
        "settlement_ts": m.raw.get("settlement_ts"), "source_endpoint": m.source_endpoint,
        "raw_json": json.dumps(m.raw, sort_keys=True, default=str), "fetched_at_utc": now,
    } for m in markets], schema=MARKET_SCHEMA)


def _write_atomic(path: Path, table: pa.Table) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".parquet.tmp")
    pq.write_table(table, tmp, compression="zstd")
    os.replace(tmp, path)


class Backfill:
    def __init__(self, root: Path, client: KalshiClient, logger: logging.Logger) -> None:
        self.root = root
        self.client = client
        self.logger = logger
        self.root.mkdir(parents=True, exist_ok=True)

    def unit_path(self, series: str, game_date: date) -> Path:
        return (self.root / "candles" / f"period_minutes={PERIOD_MINUTES}" / f"series={series}"
                / f"game_date={game_date.isoformat()}" / "part-000.parquet")

    def markets_path(self, series: str, game_date: date) -> Path:
        return self.root / "markets" / f"series={series}" / f"game_date={game_date.isoformat()}" / "markets.parquet"

    def discover(self, series: str) -> list[Market]:
        return merge_listings(series, self.client.historical_markets(series), self.client.live_markets(series))

    def run_unit(self, series: str, game_date: date, markets: list[Market], now: datetime) -> dict[str, Any]:
        summary: dict[str, Any] = {"series": series, "game_date": game_date.isoformat(), "markets": len(markets),
                                   "rows": 0, "requests": 0, "errors": 0, "no_range": 0,
                                   "fetched_at_utc": now.isoformat()}
        if not all(m.settled for m in markets):
            summary["status"] = "unsettled_retry_next_run"
            return self._finish(summary)
        rows: list[dict[str, Any]] = []
        for market in markets:
            span = fetch_range(market)
            if span is None:
                summary["no_range"] += 1
                continue
            result = self.client.candlesticks(market.ticker, start_ts=span[0], end_ts=span[1],
                                              period_interval=PERIOD_MINUTES, series_ticker=series,
                                              historical=market.source_endpoint == "historical")
            summary["requests"] += result["windows"]
            for error in result["errors"]:
                summary["errors"] += 1
                log_event(self.logger, "candles_error", ticker=market.ticker, status=error.get("status"),
                          body=str(error.get("body"))[:200])
            try:
                rows.extend(candle_row(market, c, now) for c in result["candlesticks"])
            except (CandleShapeError, KeyError, ValueError) as exc:
                summary["errors"] += 1
                log_event(self.logger, "candle_shape_error", ticker=market.ticker, error=str(exc)[:200])
        if summary["errors"]:
            summary["status"] = "incomplete_retry_next_run"
            return self._finish(summary)
        unique = {(r["ticker"], r["end_period_utc"]): r for r in rows}
        table = pa.Table.from_pylist(sorted(unique.values(), key=lambda r: (r["ticker"], r["end_period_utc"])),
                                     schema=CANDLE_SCHEMA)
        _write_atomic(self.markets_path(series, game_date), _markets_table(markets, now))
        _write_atomic(self.unit_path(series, game_date), table)
        summary["rows"] = table.num_rows
        summary["status"] = "complete"
        return self._finish(summary)

    def _finish(self, summary: dict[str, Any]) -> dict[str, Any]:
        with (self.root / "manifest.jsonl").open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(summary) + "\n")
        log_event(self.logger, "unit_done", **summary)
        return summary


def group_units(markets: Iterable[Market], start: date | None, end: date | None) -> dict[date, list[Market]]:
    units: dict[date, list[Market]] = {}
    for market in markets:
        if (start and market.game_date < start) or (end and market.game_date > end):
            continue
        units.setdefault(market.game_date, []).append(market)
    return dict(sorted(units.items()))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--series", default=",".join(SERIES), help="comma list of Kalshi series tickers")
    parser.add_argument("--start", type=date.fromisoformat, default=None, help="first game date")
    parser.add_argument("--end", type=date.fromisoformat, default=None, help="last game date, default yesterday")
    parser.add_argument("--max-units", type=int, default=None, help="stop after this many fetched units")
    parser.add_argument("--min-interval", type=float, default=0.1, help="seconds between requests")
    parser.add_argument("--root", type=Path, default=None)
    args = parser.parse_args(argv)

    now = datetime.now(timezone.utc).replace(microsecond=0)
    end = args.end or (now.date() - timedelta(days=1))
    root = args.root or (lake_storage_root() / "raw" / "kalshi" / "nba_candles" / DATASET_VERSION)
    root.mkdir(parents=True, exist_ok=True)
    logger = configure_logging(str(root / "backfill.log"))
    client = KalshiClient(ReadOnlyHttpClient(name="kalshi-candle-backfill", min_interval_s=args.min_interval,
                                             logger=logger, user_agent="tradelab-ai-candle-backfill/1.0"))
    job = Backfill(root, client, logger)
    totals = {"units": 0, "skipped": 0, "rows": 0, "errors": 0, "unfinished": 0}
    started = time.monotonic()
    for series in (s.strip() for s in args.series.split(",") if s.strip()):
        units = group_units(job.discover(series), args.start, end)
        log_event(logger, "series_discovered", series=series, units=len(units),
                  markets=sum(len(v) for v in units.values()))
        for game_date, markets in units.items():
            if args.max_units is not None and totals["units"] >= args.max_units:
                break
            if job.unit_path(series, game_date).exists():
                totals["skipped"] += 1
                continue
            summary = job.run_unit(series, game_date, markets, now)
            totals["units"] += 1
            totals["rows"] += summary["rows"]
            totals["errors"] += summary["errors"]
            totals["unfinished"] += summary["status"] != "complete"
    log_event(logger, "backfill_finished", seconds=round(time.monotonic() - started),
              requests=client.http.request_count, **totals)
    return 0 if totals["errors"] == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
