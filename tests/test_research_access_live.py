"""Live GCS checks for the research catalog.

Skipped when gcloud cannot mint a token. The lake root is an empty temporary
directory so a GCS query cannot silently read the local backup.
"""

from __future__ import annotations

import os
import sys
import tempfile
import threading
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from query import catalog
from query.examples import EXAMPLES, run_examples
from query.research import ResearchCatalog

PRICE_SQL = """
SELECT condition_id, token_id, fidelity, price, source_season, observation_month, source_revision
FROM polymarket.prices
WHERE source_season = '2023-24'
  AND observation_month = '2023-12'
  AND fidelity = 'hourly'
LIMIT 5
"""


class LiveResearchTests(unittest.TestCase):
    def setUp(self) -> None:
        try:
            token = catalog.gcloud_access_token()
        except RuntimeError as exc:
            self.skipTest(str(exc))
        if not token:
            self.skipTest("gcloud returned an empty access token")

    def test_gcs_query_ignores_an_empty_local_lake(self) -> None:
        previous = os.environ.get("TRADELAB_LAKE_ROOT")
        try:
            with tempfile.TemporaryDirectory() as empty_lake:
                os.environ["TRADELAB_LAKE_ROOT"] = empty_lake
                research = ResearchCatalog(storage="gcs", timeout_seconds=180)
                result = research.query(PRICE_SQL)
        finally:
            if previous is None:
                os.environ.pop("TRADELAB_LAKE_ROOT", None)
            else:
                os.environ["TRADELAB_LAKE_ROOT"] = previous
        self.assertGreater(result.row_count, 0)
        self.assertFalse(result.truncated)
        self.assertEqual(result.revisions["polymarket_backend"], "gcs")
        self.assertFalse(result.revisions["polymarket_fallback"])
        self.assertTrue(result.rows[0]["condition_id"])
        self.assertIsInstance(result.rows[0]["condition_id"], str)
        self.assertEqual(result.rows[0]["source_season"], "2023-24")
        self.assertTrue(result.provenance.source_revisions.get("polymarket_lake") or result.revisions.get("polymarket_revision"))

    def test_two_research_queries_run_independently(self) -> None:
        research = ResearchCatalog(storage="gcs", timeout_seconds=180)
        outcomes: list[int] = []
        errors: list[BaseException] = []

        def run() -> None:
            try:
                result = research.query(PRICE_SQL)
                outcomes.append(result.row_count)
            except BaseException as exc:  # noqa: BLE001 - collected across threads
                errors.append(exc)

        first = threading.Thread(target=run)
        second = threading.Thread(target=run)
        first.start()
        second.start()
        first.join()
        second.join()
        self.assertEqual(errors, [])
        self.assertEqual(sorted(outcomes), [5, 5])

    def test_documented_examples_return_rows(self) -> None:
        previous = os.environ.get("TRADELAB_LAKE_ROOT")
        try:
            with tempfile.TemporaryDirectory() as empty_lake:
                os.environ["TRADELAB_LAKE_ROOT"] = empty_lake
                summaries = run_examples(ResearchCatalog(storage="gcs", timeout_seconds=180))
        finally:
            if previous is None:
                os.environ.pop("TRADELAB_LAKE_ROOT", None)
            else:
                os.environ["TRADELAB_LAKE_ROOT"] = previous
        by_id = {item["id"]: item for item in summaries}
        self.assertGreaterEqual(by_id["discover"]["physical_nba"], 32)
        self.assertGreater(by_id["describe_injury"]["row_count"], 5)
        for example in EXAMPLES:
            item = by_id[example["id"]]
            self.assertGreater(item["row_count"], 0, example["id"])
            self.assertFalse(item["truncated"], example["id"])
        self.assertIn("nba.team_game_logs", by_id["provenance"]["provenance"]["source_revisions"])
        rolling = by_id["rolling_without_future"]
        self.assertTrue(any("game_date" in warning for warning in rolling["warnings"]))

    def test_sample_game_has_price_observations_in_its_month(self) -> None:
        previous = os.environ.get("TRADELAB_LAKE_ROOT")
        try:
            with tempfile.TemporaryDirectory() as empty_lake:
                os.environ["TRADELAB_LAKE_ROOT"] = empty_lake
                research = ResearchCatalog(storage="gcs", timeout_seconds=180)
                mappings = research.get_game_mappings("no_price_observations", nba_game_id="0022400061")
        finally:
            if previous is None:
                os.environ.pop("TRADELAB_LAKE_ROOT", None)
            else:
                os.environ["TRADELAB_LAKE_ROOT"] = previous
        self.assertEqual(mappings.rows, [])
        self.assertEqual(len(mappings.checked), 1)
        self.assertGreater(mappings.checked[0]["market_count"], 0)
        self.assertGreater(mappings.checked[0]["priced_market_count"], 0)
        self.assertIn("2024-10", mappings.checked[0]["partitions"]["observation_months"])


if __name__ == "__main__":
    unittest.main()
