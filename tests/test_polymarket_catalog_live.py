"""Live GCS checks for the Polymarket NBA catalog.

Skipped when gcloud cannot mint an access token. GCS mode is pointed at an
empty temporary lake root so it cannot use ~/.tradelab/lake. Tokens are hashed
before any assertion output; the bearer token is not stored on the result.
"""

from __future__ import annotations

import hashlib
import os
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from query import catalog

REVISION = "a093af1820a6050f6d9c02f0282b56ca52b9acad"


def _token_digest(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


class LiveCatalogTests(unittest.TestCase):
    def test_gcs_partition_and_fresh_token_per_connection(self) -> None:
        try:
            probe = catalog.gcloud_access_token()
        except RuntimeError as exc:
            self.skipTest(str(exc))
        if not probe:
            self.skipTest("gcloud returned an empty access token")

        calls: list[str] = []
        real = catalog.gcloud_access_token

        def wrapped() -> str:
            token = real()
            calls.append(_token_digest(token))
            return token

        catalog.gcloud_access_token = wrapped
        previous_root = os.environ.get("TRADELAB_LAKE_ROOT")
        first = None
        second = None
        try:
            with tempfile.TemporaryDirectory() as empty_lake:
                os.environ["TRADELAB_LAKE_ROOT"] = empty_lake
                first = catalog.connect(attach_postgres=False, require_complete=True, storage="gcs")
            self.assertEqual(len(calls), 1)
            self.assertFalse(catalog.refresh_gcs(first))
            self.assertEqual(len(calls), 1)
            self.assertTrue(catalog.refresh_gcs(first, force=True))
            self.assertEqual(len(calls), 2)

            price = first.execute(
                """
                SELECT condition_id, token_id, fidelity, price, source_season,
                       observation_month, source_revision
                FROM prices
                WHERE source_season = '2023-24'
                  AND observation_month = '2023-12'
                LIMIT 1
                """
            ).fetchone()
            self.assertIsNotNone(price)
            self.assertEqual(price[2], "hourly")
            self.assertEqual(price[4], "2023-24")
            self.assertEqual(price[5], "2023-12")
            self.assertEqual(price[6], REVISION)
            self.assertTrue(price[0])
            self.assertTrue(price[1])

            trade = first.execute(
                """
                SELECT transaction_hash, condition_id, source_season, observation_month, source_revision
                FROM trades
                WHERE source_season = '2023-24'
                LIMIT 1
                """
            ).fetchone()
            self.assertIsNotNone(trade)
            self.assertEqual(trade[2], "2023-24")
            self.assertEqual(trade[4], REVISION)
            self.assertTrue(trade[0])
            self.assertTrue(trade[3])

            second = catalog.connect(attach_postgres=False, require_complete=True, storage="gcs")
            self.assertEqual(len(calls), 3)
            self.assertIn(second, catalog._gcs_token_issued_at)
            self.assertGreaterEqual(
                catalog._gcs_token_issued_at[second],
                catalog._gcs_token_issued_at[first],
            )
            secret_names = {row[0] for row in second.execute("SELECT name FROM duckdb_secrets()").fetchall()}
            self.assertIn("tradelab_gcs", secret_names)
            second_price = second.execute(
                """
                SELECT count(*)
                FROM prices
                WHERE source_season = '2023-24'
                  AND observation_month = '2023-12'
                """
            ).fetchone()
            self.assertEqual(second_price, (280,))
            trade_count = second.execute(
                """
                SELECT count(*)
                FROM trades
                WHERE source_season = '2023-24'
                  AND observation_month = '2023-12'
                """
            ).fetchone()
            self.assertIsNotNone(trade_count)
            self.assertGreater(trade_count[0], 0)
        finally:
            catalog.gcloud_access_token = real
            if previous_root is None:
                os.environ.pop("TRADELAB_LAKE_ROOT", None)
            else:
                os.environ["TRADELAB_LAKE_ROOT"] = previous_root
            if first is not None:
                first.close()
            if second is not None:
                second.close()

    def test_local_mode_reads_the_real_revision(self) -> None:
        previous_root = os.environ.get("TRADELAB_LAKE_ROOT")
        os.environ.pop("TRADELAB_LAKE_ROOT", None)
        connection = None
        try:
            if not catalog.complete_marker(REVISION).is_file():
                self.skipTest(f"local export marker missing at {catalog.complete_marker(REVISION)}")
            connection = catalog.connect(attach_postgres=False, require_complete=True, storage="local")
            price_count = connection.execute(
                """
                SELECT count(*)
                FROM prices
                WHERE source_season = '2023-24' AND observation_month = '2023-12'
                """
            ).fetchone()
            trade_count = connection.execute(
                """
                SELECT count(*)
                FROM trades
                WHERE source_season = '2023-24' AND observation_month = '2023-12'
                """
            ).fetchone()
            self.assertEqual(price_count, (280,))
            self.assertIsNotNone(trade_count)
            self.assertGreater(trade_count[0], 0)
        finally:
            if connection is not None:
                connection.close()
            if previous_root is None:
                os.environ.pop("TRADELAB_LAKE_ROOT", None)
            else:
                os.environ["TRADELAB_LAKE_ROOT"] = previous_root

    def test_local_mode_fails_when_the_revision_directory_is_empty(self) -> None:
        previous_root = os.environ.get("TRADELAB_LAKE_ROOT")
        try:
            with tempfile.TemporaryDirectory() as empty_lake:
                os.environ["TRADELAB_LAKE_ROOT"] = empty_lake
                with self.assertRaises(catalog.LocalLakeError) as caught:
                    catalog.connect(attach_postgres=False, require_complete=True, storage="local")
            self.assertIn("does not read GCS", str(caught.exception))
        finally:
            if previous_root is None:
                os.environ.pop("TRADELAB_LAKE_ROOT", None)
            else:
                os.environ["TRADELAB_LAKE_ROOT"] = previous_root


if __name__ == "__main__":
    unittest.main()
