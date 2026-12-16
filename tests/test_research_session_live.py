"""Live ResearchSession timings and authorization against real GCS/PostgreSQL."""

from __future__ import annotations

import os
import time
import unittest
from pathlib import Path
from uuid import uuid4

from query.provenance_store import finish_experiment, get_experiment, research_output_root, start_experiment
from query.research import ResearchCatalog, ResearchModeError
from query.session import ResearchSession


@unittest.skipUnless(os.environ.get("TRADELAB_LIVE_TESTS") == "1" or Path.home().joinpath("google-cloud-sdk/bin/gcloud").is_file(), "gcloud available or TRADELAB_LIVE_TESTS=1")
class ResearchSessionLiveTests(unittest.TestCase):
    def test_session_timings_and_authorization(self) -> None:
        research = ResearchCatalog(storage="gcs")
        experiment = start_experiment(
            agent_id="live-session-test",
            objective=f"session live {uuid4().hex[:8]}",
            tags=["live"],
        )
        timings: dict[str, float] = {}
        with ResearchSession(
            storage="gcs",
            experiment_id=experiment["experiment_id"],
            record_provenance=True,
            agent_id="live-session-test",
        ) as session:
            t0 = time.perf_counter()
            pg = session.query(
                "SELECT nba_game_id FROM crosswalk.verified_games WHERE nba_game_id = '0022400061' LIMIT 1",
                research_mode="historical",
            )
            timings["postgres_first"] = round(time.perf_counter() - t0, 3)
            self.assertEqual(pg.row_count, 1)
            self.assertFalse(session.lake_ready)
            t0 = time.perf_counter()
            session.query(
                "SELECT nba_game_id FROM crosswalk.verified_games WHERE nba_game_id = '0022400061' LIMIT 1",
                research_mode="historical",
            )
            timings["postgres_second"] = round(time.perf_counter() - t0, 3)
            t0 = time.perf_counter()
            lake = session.query(
                """
                SELECT game_id FROM nba.schedule
                WHERE game_id = '0022400061' LIMIT 1
                """,
                research_mode="historical",
            )
            timings["lake_first"] = round(time.perf_counter() - t0, 3)
            self.assertTrue(session.lake_ready)
            t0 = time.perf_counter()
            session.query(
                "SELECT game_id FROM nba.schedule WHERE game_id = '0022400061' LIMIT 1",
                research_mode="historical",
            )
            timings["lake_second"] = round(time.perf_counter() - t0, 3)
            for mode in ("pregame", "live"):
                with self.assertRaises(ResearchModeError):
                    session.query("SELECT 1", research_mode=mode)
            timings.update(session.setup_timings)
        finish_experiment(experiment["experiment_id"], "completed")
        history = get_experiment(experiment["experiment_id"])
        statuses = [step["execution_status"] for step in history["steps"]]
        self.assertIn("rejected", statuses)
        self.assertIn("succeeded", statuses)
        # Subsequent lake query should be far cheaper than first-time setup.
        self.assertLess(timings["lake_second"], timings["lake_first"])
        self.assertLess(timings["postgres_second"], 2.0)
        print("session_live_timings", timings)

    def test_describe_reads_postgres_definitions(self) -> None:
        research = ResearchCatalog()
        description = research.describe_dataset("nba.schedule")
        start = next(column for column in description.columns if column["column_name"] == "start_time")
        self.assertEqual(start.get("definition_status"), "documented")
        self.assertIn("Scheduled tip-off", start["definition"])
        self.assertEqual(start.get("timestamp_role"), "scheduled_start_time_utc")
        mapping = research.get_game_mappings("verified", nba_game_id="0022400061")
        self.assertEqual(mapping.identity_confidence, "high")
        self.assertFalse(mapping.actual_tip_off_available)
        self.assertEqual(mapping.rows[0]["scheduled_time_agreement"], "equal")


if __name__ == "__main__":
    unittest.main()
