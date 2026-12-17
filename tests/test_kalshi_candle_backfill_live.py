"""Live check: fetch 1-minute candles for one settled Kalshi NBA game market.

Skips when Kalshi is unreachable. Public read-only endpoints; no key is used.
"""

from __future__ import annotations

import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

import pyarrow.parquet as pq

from ingestion import kalshi_candle_backfill as bf


class KalshiCandleLiveTests(unittest.TestCase):
    def test_one_settled_game_unit(self) -> None:
        client = bf.KalshiClient(bf.ReadOnlyHttpClient(name="kalshi-candle-live-test", min_interval_s=0.1,
                                                       user_agent="tradelab-ai-candle-backfill-test/1.0"))
        try:
            payload = client.http.get(f"{bf.KALSHI_REST}/historical/markets", {"series_ticker": "KXNBAGAME", "limit": 20})
        except Exception as exc:  # network or API unavailable
            self.skipTest(f"Kalshi unreachable: {exc}")
        markets = bf.merge_listings("KXNBAGAME", (payload or {}).get("markets") or [], [])
        settled = [m for m in markets if m.settled and bf.fetch_range(m)]
        if not settled:
            self.skipTest("no settled NBA game market listed")
        market = settled[0]
        with tempfile.TemporaryDirectory() as tmp:
            job = bf.Backfill(Path(tmp), client, bf.logging.getLogger("test"))
            summary = job.run_unit("KXNBAGAME", market.game_date, [market], datetime.now(timezone.utc))
            self.assertEqual(summary["status"], "complete", summary)
            table = pq.ParquetFile(job.unit_path("KXNBAGAME", market.game_date)).read()
            self.assertGreater(table.num_rows, 0)
            self.assertEqual(table.schema.names, bf.CANDLE_SCHEMA.names)


if __name__ == "__main__":
    unittest.main()
