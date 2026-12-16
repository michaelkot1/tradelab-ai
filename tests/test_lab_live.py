"""Live checks against real data. Skipped automatically when GCS or PostgreSQL is unreachable.

Read-only: builds the cohort and runs a dry run. Writes nothing.
"""

from __future__ import annotations

import unittest
from pathlib import Path

from lab.contracts import load_spec
from lab.pipeline import run_pipeline

SPEC = Path(__file__).resolve().parent.parent / "lab" / "specs" / "pilot_moneyline_2h.json"


class LiveCohortTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        try:
            from lab.datasource import SessionDataSource
            from query.session import ResearchSession

            cls.session = ResearchSession(storage="gcs", agent_id="lab-runner", record_provenance=False)
            cls.source = SessionDataSource(cls.session)
            cls.source.games()
        except Exception as exc:  # noqa: BLE001
            raise unittest.SkipTest(f"Live data unavailable: {type(exc).__name__}")

    @classmethod
    def tearDownClass(cls) -> None:
        cls.session.close()

    def test_cohort_reconciles_and_holdout_is_last_five_months(self) -> None:
        strategy, experiment = load_spec(SPEC)
        result = run_pipeline(self.source, strategy, experiment, dry_run=True)
        cohort = result.cohort
        self.assertTrue(cohort.is_consistent())
        recon = cohort.reconciliation()
        self.assertEqual(recon["holdout"] + recon["dev_included"] + recon["dev_excluded"], recon["total_verified"], recon)
        self.assertGreater(len(cohort.included), 2000)
        self.assertGreater(cohort.holdout_games, 0)
        self.assertTrue(result.gates_passed)
        self.assertLess(str(cohort.frame["scheduled_start_utc"].max())[:10], cohort.holdout_start)


if __name__ == "__main__":
    unittest.main()
