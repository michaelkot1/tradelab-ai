from __future__ import annotations

import json
import tempfile
import unittest
from datetime import date, datetime, timezone
from pathlib import Path

import pyarrow.parquet as pq

from ingestion import kalshi_candle_backfill as bf

NOW = datetime(2026, 12, 17, 12, 0, tzinfo=timezone.utc)


def raw_market(ticker: str = "KXNBAGAME-26FEB28TORWAS-WAS", status: str = "finalized",
               open_time: str = "2026-02-26T14:06:00Z", settle: str | None = "2026-03-01T02:43:27.071001Z") -> dict:
    return {"ticker": ticker, "event_ticker": ticker.rsplit("-", 1)[0], "status": status, "title": "Washington wins",
            "yes_sub_title": "Washington", "open_time": open_time, "close_time": "2026-03-01T02:40:00Z",
            "settlement_ts": settle, "result": "no"}


def candle(ts: int, close: str | None = "0.1400", volume: object = "62.00") -> dict:
    return {"end_period_ts": ts, "open_interest": "19818.00", "volume": volume,
            "price": {"open": close, "high": close, "low": close, "close": close, "mean": close, "previous": "0.1500"},
            "yes_bid": {"open": "0.1300", "high": "0.1300", "low": "0.1300", "close": "0.1300"},
            "yes_ask": {"open": "0.1500", "high": "0.1500", "low": "0.1400", "close": "0.1400"}}


class FakeClient:
    def __init__(self, candles: list[dict] | None = None, errors: list[dict] | None = None) -> None:
        self.calls: list[dict] = []
        self.candles = candles if candles is not None else [candle(1772250780), candle(1772250780), candle(1772250720)]
        self.errors = errors or []

    def candlesticks(self, ticker, *, start_ts, end_ts, period_interval, series_ticker, historical):
        self.calls.append({"ticker": ticker, "start_ts": start_ts, "end_ts": end_ts,
                           "period_interval": period_interval, "historical": historical})
        return {"candlesticks": self.candles, "errors": self.errors, "windows": 1}


class ParsingTests(unittest.TestCase):
    def test_game_date_from_event_ticker(self) -> None:
        self.assertEqual(bf.game_date_from_ticker("KXNBAGAME-26FEB28TORWAS"), date(2026, 2, 28))
        self.assertEqual(bf.game_date_from_ticker("KXNBASPREAD-25APR30GSWHOU"), date(2025, 4, 30))
        self.assertIsNone(bf.game_date_from_ticker("KXNBAGAME-NODATE"))
        self.assertIsNone(bf.game_date_from_ticker("KXNBAGAME-26FEB31TORWAS"))

    def test_historical_listing_wins_over_live(self) -> None:
        both = raw_market()
        only_live = raw_market("KXNBAGAME-26DEC16LALMIN-LAL", open_time="2026-12-13T02:06:19Z",
                               settle="2026-12-17T05:15:57Z")
        markets = bf.merge_listings("KXNBAGAME", historical=[both], live=[both, only_live])
        by_ticker = {m.ticker: m.source_endpoint for m in markets}
        self.assertEqual(by_ticker, {both["ticker"]: "historical", only_live["ticker"]: "live"})

    def test_market_without_dated_ticker_is_dropped(self) -> None:
        self.assertIsNone(bf.parse_market({"ticker": "X", "event_ticker": "KXNBAGAME-ABC"}, "KXNBAGAME", "live"))

    def test_range_runs_from_open_to_settlement_plus_margin(self) -> None:
        market = bf.parse_market(raw_market(), "KXNBAGAME", "historical")
        start, end = bf.fetch_range(market)
        self.assertEqual(start, int(datetime(2026, 2, 26, 14, 6, tzinfo=timezone.utc).timestamp()))
        self.assertEqual(end, int(datetime(2026, 3, 1, 2, 45, 27, 71001, tzinfo=timezone.utc).timestamp()))

    def test_range_falls_back_to_close_time(self) -> None:
        market = bf.parse_market(raw_market(settle=None), "KXNBAGAME", "historical")
        self.assertEqual(bf.fetch_range(market)[1], int(datetime(2026, 3, 1, 2, 42, tzinfo=timezone.utc).timestamp()))

    def test_candle_row_keeps_nulls_and_converts_dollars(self) -> None:
        market = bf.parse_market(raw_market(), "KXNBAGAME", "historical")
        row = bf.candle_row(market, candle(1772250780, close=None), NOW)
        self.assertIsNone(row["price_close"])
        self.assertEqual(row["yes_bid_close"], 0.13)
        self.assertEqual(row["volume"], 62.0)
        self.assertEqual(row["end_period_utc"], datetime.fromtimestamp(1772250780, timezone.utc))

    def test_numeric_candle_field_is_rejected_not_guessed(self) -> None:
        market = bf.parse_market(raw_market(), "KXNBAGAME", "historical")
        with self.assertRaises(bf.CandleShapeError):
            bf.candle_row(market, candle(1772250780, volume=62), NOW)


class UnitTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def job(self, client: FakeClient) -> bf.Backfill:
        return bf.Backfill(self.root, client, bf.logging.getLogger("test"))

    def manifest(self) -> list[dict]:
        return [json.loads(line) for line in (self.root / "manifest.jsonl").read_text().splitlines()]

    def test_complete_unit_is_written_deduplicated_and_sorted(self) -> None:
        client = FakeClient()
        job = self.job(client)
        market = bf.parse_market(raw_market(), "KXNBAGAME", "historical")
        summary = job.run_unit("KXNBAGAME", market.game_date, [market], NOW)
        self.assertEqual(summary["status"], "complete")
        self.assertTrue(client.calls[0]["historical"])
        self.assertEqual(client.calls[0]["period_interval"], 1)
        table = pq.read_table(job.unit_path("KXNBAGAME", market.game_date))
        self.assertEqual(table.num_rows, 2)
        self.assertEqual(table.column("end_period_utc").to_pylist(),
                         sorted(table.column("end_period_utc").to_pylist()))
        self.assertTrue(job.markets_path("KXNBAGAME", market.game_date).exists())
        self.assertEqual(self.manifest()[0]["rows"], 2)

    def test_live_market_uses_live_endpoint(self) -> None:
        client = FakeClient()
        market = bf.parse_market(raw_market(), "KXNBAGAME", "live")
        self.job(client).run_unit("KXNBAGAME", market.game_date, [market], NOW)
        self.assertFalse(client.calls[0]["historical"])

    def test_request_error_leaves_unit_unwritten(self) -> None:
        job = self.job(FakeClient(errors=[{"status": 500, "body": "boom"}]))
        market = bf.parse_market(raw_market(), "KXNBAGAME", "historical")
        summary = job.run_unit("KXNBAGAME", market.game_date, [market], NOW)
        self.assertEqual(summary["status"], "incomplete_retry_next_run")
        self.assertFalse(job.unit_path("KXNBAGAME", market.game_date).exists())

    def test_shape_error_leaves_unit_unwritten(self) -> None:
        job = self.job(FakeClient(candles=[candle(1772250780, volume=62)]))
        market = bf.parse_market(raw_market(), "KXNBAGAME", "historical")
        self.assertEqual(job.run_unit("KXNBAGAME", market.game_date, [market], NOW)["status"],
                         "incomplete_retry_next_run")
        self.assertFalse(job.unit_path("KXNBAGAME", market.game_date).exists())

    def test_unsettled_market_defers_whole_unit(self) -> None:
        client = FakeClient()
        job = self.job(client)
        done = bf.parse_market(raw_market(), "KXNBAGAME", "live")
        open_ = bf.parse_market(raw_market("KXNBAGAME-26FEB28TORWAS-TOR", status="active"), "KXNBAGAME", "live")
        summary = job.run_unit("KXNBAGAME", done.game_date, [done, open_], NOW)
        self.assertEqual(summary["status"], "unsettled_retry_next_run")
        self.assertEqual(client.calls, [])
        self.assertFalse(job.unit_path("KXNBAGAME", done.game_date).exists())

    def test_group_units_filters_dates(self) -> None:
        a = bf.parse_market(raw_market(), "KXNBAGAME", "historical")
        b = bf.parse_market(raw_market("KXNBAGAME-25APR30GSWHOU-HOU"), "KXNBAGAME", "historical")
        units = bf.group_units([a, b], start=date(2026, 1, 1), end=None)
        self.assertEqual(list(units), [date(2026, 2, 28)])


if __name__ == "__main__":
    unittest.main()
