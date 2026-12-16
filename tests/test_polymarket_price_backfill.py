from __future__ import annotations

import json
import tempfile
import unittest
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pyarrow.parquet as pq

from ingestion import polymarket_price_backfill as bf

NOW = datetime(2026, 12, 16, 12, 0, tzinfo=timezone.utc)


def event(markets: list[dict]) -> dict:
    return {"id": "e1", "slug": "nba-nyk-cha-2026-12-10", "title": "Knicks vs. Hornets", "markets": markets}


def raw_market(kind: str, mid: str = "m1", created: str = "2026-12-01T00:00:00Z", end: str = "2026-12-11T00:00:00Z") -> dict:
    return {"id": mid, "conditionId": "0xabc", "question": "q", "sportsMarketType": kind, "line": 1.5,
            "outcomes": '["Knicks", "Hornets"]', "clobTokenIds": '["t0", "t1"]', "createdAt": created,
            "endDate": end, "closed": True, "gameStartTime": "2026-12-11 00:00:00+00"}


class FakeClient:
    def __init__(self, fail_token: str | None = None) -> None:
        self.calls: list[tuple] = []
        self.fail_token = fail_token

    def prices_history(self, token_id, *, start, end, bucket_seconds):
        self.calls.append((token_id, start, end, bucket_seconds))
        if token_id == self.fail_token:
            return {"status": 500, "error": "boom", "data": []}
        return {"status": 200, "error": None, "data": [
            {"timestamp": start, "price": 0.5, "resolution_seconds": bucket_seconds},
            {"timestamp": start, "price": 0.5, "resolution_seconds": bucket_seconds},
        ]}


class ClassificationTests(unittest.TestCase):
    def test_classes(self) -> None:
        self.assertEqual(bf.market_class("moneyline"), "core")
        self.assertEqual(bf.market_class("spreads"), "core")
        self.assertEqual(bf.market_class("q1_totals"), "game")
        self.assertEqual(bf.market_class("points"), "prop")
        self.assertEqual(bf.market_class(None), "game")

    def test_tokens_both_for_core_first_only_otherwise(self) -> None:
        core = bf.markets_from_event(event([raw_market("moneyline")]), "2026-12-10")[0]
        prop = bf.markets_from_event(event([raw_market("points")]), "2026-12-10")[0]
        self.assertEqual(bf.tokens_to_fetch(core), [0, 1])
        self.assertEqual(bf.tokens_to_fetch(prop), [0])

    def test_market_without_tokens_is_dropped(self) -> None:
        raw = raw_market("moneyline")
        raw["clobTokenIds"] = None
        self.assertEqual(bf.markets_from_event(event([raw]), "2026-12-10"), [])

    def test_parse_gamma_timestamp_formats(self) -> None:
        self.assertEqual(bf.parse_ts("2026-12-11 00:00:00+00"), datetime(2026, 12, 11, tzinfo=timezone.utc))
        self.assertEqual(bf.parse_ts("2026-12-11T00:00:00Z"), datetime(2026, 12, 11, tzinfo=timezone.utc))
        self.assertIsNone(bf.parse_ts("nonsense"))


class WindowTests(unittest.TestCase):
    def test_windows_respect_api_limit_and_retention(self) -> None:
        market = bf.markets_from_event(event([raw_market("moneyline", created="2026-09-01T00:00:00Z")]), "2026-12-10")[0]
        windows = bf.fetch_windows(market, 300, NOW)
        self.assertTrue(windows)
        self.assertGreaterEqual(windows[0][0], int((NOW - timedelta(days=bf.RETENTION_DAYS[300])).timestamp()))
        for start, end in windows:
            self.assertLessEqual(end - start, int(bf.MAX_WINDOW.total_seconds()))
        self.assertEqual(windows[-1][1], int((datetime(2026, 12, 11, tzinfo=timezone.utc) + bf.AFTER_END).timestamp()))

    def test_one_minute_window_starts_at_retention_floor(self) -> None:
        market = bf.markets_from_event(event([raw_market("moneyline")]), "2026-12-10")[0]
        windows = bf.fetch_windows(market, 60, NOW)
        self.assertEqual(windows[0][0], int((NOW - timedelta(days=bf.RETENTION_DAYS[60])).timestamp()))

    def test_window_never_reaches_past_now(self) -> None:
        market = bf.markets_from_event(event([raw_market("moneyline", end="2026-12-16T11:00:00Z")]), "2026-12-15")[0]
        self.assertEqual(bf.fetch_windows(market, 60, NOW)[-1][1], int(NOW.timestamp()))


class PlanTests(unittest.TestCase):
    def test_priority_order_and_retention_skip(self) -> None:
        days = [date(2026, 10, 1), date(2026, 12, 10), date(2026, 12, 14)]
        units = list(bf.plan_units(days, date(2026, 12, 16), ["core", "game", "prop"], [60, 300]))
        self.assertEqual(units[0], (60, "core", date(2026, 12, 10)))
        self.assertNotIn((60, "core", date(2026, 10, 1)), units)
        self.assertNotIn((300, "core", date(2026, 10, 1)), units)
        pairs = [(b, c) for b, c, _ in units]
        self.assertLess(pairs.index((300, "core")), pairs.index((60, "game")))
        self.assertLess(pairs.index((60, "prop")), pairs.index((300, "game")))


class UnitRunTests(unittest.TestCase):
    def test_unit_writes_deduplicated_parquet_and_manifest(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            client = FakeClient()
            job = bf.Backfill(Path(tmp), client, bf.configure_logging(None))
            markets = bf.markets_from_event(event([raw_market("moneyline"), raw_market("points", mid="m2")]), "2026-12-10")
            summary = job.run_unit(markets, 60, "core", "2026-12-10", NOW)
            self.assertEqual(summary["status"], "complete")
            self.assertEqual({c[0] for c in client.calls}, {"t0", "t1"})
            table = pq.read_table(job.unit_path(60, "core", "2026-12-10"))
            self.assertEqual(table.num_rows, len(client.calls))
            self.assertEqual(set(table.column("market_id").to_pylist()), {"m1"})
            manifest = [json.loads(line) for line in (Path(tmp) / "manifest.jsonl").read_text().splitlines()]
            self.assertEqual(manifest[0]["rows"], table.num_rows)

    def test_errors_leave_unit_for_next_run(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            job = bf.Backfill(Path(tmp), FakeClient(fail_token="t1"), bf.configure_logging(None))
            markets = bf.markets_from_event(event([raw_market("moneyline")]), "2026-12-10")
            summary = job.run_unit(markets, 60, "core", "2026-12-10", NOW)
            self.assertEqual(summary["status"], "incomplete_retry_next_run")
            self.assertFalse(job.unit_path(60, "core", "2026-12-10").exists())


    def test_day_without_markets_is_not_marked_done(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            job = bf.Backfill(Path(tmp), FakeClient(), bf.configure_logging(None))
            summary = job.run_unit([], 60, "core", "2026-12-09", NOW)
            self.assertEqual(summary["status"], "no_markets_retry_next_run")
            self.assertFalse(job.unit_path(60, "core", "2026-12-09").exists())


if __name__ == "__main__":
    unittest.main()
