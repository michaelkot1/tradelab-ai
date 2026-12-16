"""Runner, artifacts, idempotence, decisions, and the migration file (no database needed)."""

from __future__ import annotations

import hashlib
import json
import os
import re
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import joblib
import pandas as pd

from db.migrate import migration_files, sql_recreates_dropped_price_or_trade_tables
from lab.runner import record_decision, run_experiment
from tests.lab_fixtures import FixtureSource
from tests.test_lab_features import STRATEGY, experiment


class RunnerTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        patcher = mock.patch.dict(os.environ, {"TRADELAB_RESEARCH_OUTPUT_ROOT": self.tmp.name})
        patcher.start()
        self.addCleanup(patcher.stop)
        self.addCleanup(self.tmp.cleanup)
        self.exp = experiment()

    def run_it(self, **kwargs):
        return run_experiment(STRATEGY, self.exp, source=FixtureSource(), use_provenance=False, persist=False, **kwargs)

    def test_writes_checksummed_artifacts_under_the_output_root(self) -> None:
        record = self.run_it()
        self.assertEqual(record.status, "completed", record.message)
        root = Path(record.artifact_root)
        self.assertTrue(str(root).startswith(os.path.realpath(self.tmp.name)) or str(root).startswith(self.tmp.name))
        self.assertNotIn("tradelab-data-lake", str(root))
        manifest = record.report["artifacts"]
        paths = {m["path"] for m in manifest}
        self.assertTrue({"report.json", "oof_predictions.parquet", "features.parquet", "cohort.parquet",
                         "bets_logistic_fundamentals.parquet", "models/logistic_fundamentals.joblib"} <= paths)
        for item in manifest:
            data = (root / item["path"]).read_bytes()
            if item["path"] != "report.json":
                self.assertEqual(hashlib.sha256(data).hexdigest(), item["sha256"], item["path"])
        self.assertIn("estimator", joblib.load(root / "models" / "logistic_fundamentals.joblib"))
        self.assertFalse(record.persisted_to_lab_schema)

    def test_bets_artifact_tracks_every_bet(self) -> None:
        record = self.run_it()
        bets = pd.read_parquet(Path(record.artifact_root) / "bets_logistic_with_market.parquet")
        self.assertEqual(set(bets["tier"]) - {"none"}, {"high", "medium", "low"} & set(bets["tier"]))
        self.assertEqual(len(bets), record.report["evaluation_games"])
        self.assertTrue({"stake", "won", "profit", "price", "side", "edge"} <= set(bets.columns))

    def test_same_spec_is_reused_unless_forced(self) -> None:
        first = self.run_it()
        again = self.run_it()
        self.assertEqual(again.status, "reused")
        self.assertEqual(again.run_id, first.run_id)
        forced = self.run_it(force=True)
        self.assertEqual(forced.status, "completed")
        self.assertNotEqual(forced.run_id, first.run_id)
        self.assertEqual(
            json.dumps(first.report["models"], sort_keys=True), json.dumps(forced.report["models"], sort_keys=True)
        )

    def test_dry_run_writes_nothing(self) -> None:
        record = self.run_it(dry_run=True)
        self.assertEqual(record.status, "dry_run")
        self.assertEqual(list(Path(self.tmp.name).rglob("*")), [])

    def test_gate_failure_is_recorded_without_performance_numbers(self) -> None:
        record = run_experiment(STRATEGY, self.exp, source=FixtureSource(temporal_errors=["not eligible"]),
                                use_provenance=False, persist=False)
        self.assertEqual(record.status, "gate_failed")
        self.assertFalse(record.gates_passed)
        self.assertNotIn("models", record.report)
        # A failed run is not reused.
        self.assertFalse((Path(self.tmp.name) / "lab" / "by_spec").exists())

    def test_holdout_unlock_is_refused(self) -> None:
        with self.assertRaises(ValueError):
            self.run_it(holdout_unlock="approval-1")

    def test_errors_become_a_failed_record_with_a_scrubbed_message(self) -> None:
        class Broken(FixtureSource):
            def games(self):
                raise RuntimeError("boom password=hunter2")

        record = run_experiment(STRATEGY, self.exp, source=Broken(), use_provenance=False, persist=False)
        self.assertEqual(record.status, "failed")
        self.assertNotIn("hunter2", record.message)

    def test_decision_is_recorded_and_validated(self) -> None:
        record = self.run_it()
        with mock.patch("lab.runner.store.record_decision_in_db", return_value=False):
            out = record_decision(record.run_id, "rejected", "michael", "No edge over the market.")
        self.assertEqual(out["decision"], "rejected")
        saved = json.loads((Path(record.artifact_root) / "decision.json").read_text())
        self.assertEqual(saved["decided_by"], "michael")
        self.assertEqual(self.run_it().human_decision, "rejected")
        with self.assertRaises(ValueError):
            record_decision(record.run_id, "maybe", "michael")
        with self.assertRaises(ValueError):
            record_decision(record.run_id, "approved", " ")
        with self.assertRaises(ValueError):
            record_decision("../../etc", "approved", "michael")


class FindingValidationTests(unittest.TestCase):
    def test_bad_outcome_and_empty_lesson_rejected_before_db(self) -> None:
        from lab import store

        with self.assertRaises(ValueError):
            store.record_finding(None, "approved", "lesson", actor="michael")  # type: ignore[arg-type]
        with self.assertRaises(ValueError):
            store.record_finding(None, "failed", "  ", actor="michael")  # type: ignore[arg-type]
        with self.assertRaises(ValueError):
            store.record_finding(None, "failed", "lesson", actor=" ")  # type: ignore[arg-type]


class MigrationFileTests(unittest.TestCase):
    path = Path(__file__).resolve().parent.parent / "db" / "migrations" / "007_lab_schema.sql"

    def test_migration_is_discovered_and_additive(self) -> None:
        self.assertIn(self.path.name, [p.name for p in migration_files()])
        sql = self.path.read_text(encoding="utf-8")
        self.assertFalse(sql_recreates_dropped_price_or_trade_tables(sql))
        statements = [s.strip().upper() for s in sql.split(";")]
        for forbidden in ("DROP ", "DELETE ", "TRUNCATE ", "ALTER TABLE RAW", "UPDATE "):
            code = "\n".join(line for line in sql.upper().splitlines() if not line.strip().startswith("--"))
            self.assertNotIn(forbidden, code, forbidden)
        creates = re.findall(r"CREATE TABLE (?:IF NOT EXISTS )?(\S+)", sql)
        self.assertTrue(creates and all(name.startswith("lab.") for name in creates), creates)
        self.assertEqual(len(re.findall(r"CREATE TABLE ", sql)), len(re.findall(r"CREATE TABLE IF NOT EXISTS", sql)))
        self.assertTrue(statements)

    def test_historical_only_checks_present(self) -> None:
        sql = self.path.read_text(encoding="utf-8")
        self.assertEqual(sql.count("research_mode = 'historical'"), 2)
        self.assertNotIn("pregame", sql.lower().replace("-- historical research only", ""))

    def test_dossier_columns_and_outcome_buckets(self) -> None:
        sql = self.path.read_text(encoding="utf-8")
        for bucket in ("'in_progress'", "'worked'", "'failed'", "'inconclusive_budget'"):
            self.assertIn(bucket, sql)
        for column in ("hypothesis text", "parent_strategy_id uuid", "parent_finding_id uuid"):
            self.assertIn(column, sql)
        self.assertIn("CREATE TABLE IF NOT EXISTS lab.agent_calls", sql)
        for column in ("model text NOT NULL", "prompt_version text NOT NULL", "cost_usd numeric"):
            self.assertIn(column, sql)


if __name__ == "__main__":
    unittest.main()
