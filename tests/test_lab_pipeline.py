"""End-to-end pipeline on synthetic data. No GCS, no PostgreSQL."""

from __future__ import annotations

import json
import unittest

import pandas as pd

from lab.pipeline import run_pipeline
from lab.splits import walk_forward_folds
from tests.lab_fixtures import FixtureSource
from tests.test_lab_features import STRATEGY, experiment


class WalkForwardTests(unittest.TestCase):
    def test_folds_never_train_on_the_future(self) -> None:
        frame = pd.DataFrame({"game_date": pd.date_range("2025-01-01", periods=300, freq="D").repeat(2)})
        folds = walk_forward_folds(frame, min_train_games=100, test_fold_days=30)
        self.assertGreater(len(folds), 3)
        seen_test: set[int] = set()
        for fold in folds:
            train_dates = frame.iloc[fold.train_positions]["game_date"]
            test_dates = frame.iloc[fold.test_positions]["game_date"]
            self.assertTrue((train_dates < fold.window_start).all())
            self.assertTrue((test_dates >= fold.window_start).all() and (test_dates < fold.window_end).all())
            self.assertGreaterEqual(len(fold.train_positions), 100)
            self.assertFalse(seen_test & set(fold.test_positions.tolist()))
            seen_test |= set(fold.test_positions.tolist())

    def test_too_little_data_gives_no_folds(self) -> None:
        frame = pd.DataFrame({"game_date": pd.date_range("2025-01-01", periods=20)})
        self.assertEqual(walk_forward_folds(frame, 100, 30), [])


class PipelineTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.exp = experiment()
        cls.result = run_pipeline(FixtureSource(), STRATEGY, cls.exp)

    def test_completes_with_every_gate_passed(self) -> None:
        self.assertEqual(self.result.status, "completed", [g.detail for g in self.result.gates if g.failed])
        names = {g.name for g in self.result.gates}
        self.assertEqual(names, {"cohort_reconciliation", "temporal_eligibility", "feature_timestamps",
                                 "point_in_time_recomputation", "holdout_isolation"})
        self.assertTrue(self.result.gates_passed)

    def test_report_is_complete_and_json_serializable(self) -> None:
        report = self.result.report
        json.dumps(report, default=str)
        self.assertEqual(report["human_decision"], "pending")
        self.assertIn("market", report["baselines"])
        self.assertIn("closing_line_benchmark_only", report["baselines"])
        self.assertGreater(report["evaluation_games"], 100)
        for name in ("logistic_fundamentals", "logistic_with_market"):
            model = report["models"][name]
            self.assertIn("log_loss_difference_ci95", model["versus_market"])
            self.assertEqual(set(model["tiers"]) - {"tier_order_holds"}, {"high", "medium", "low", "all_bets"})
            self.assertEqual(len(model["chosen_hyperparameters_by_fold"]), len(report["folds"]))

    def test_evaluation_games_are_strictly_after_training_and_before_holdout(self) -> None:
        oof = self.result.oof
        self.assertTrue((pd.to_datetime(oof["game_date"]) < pd.Timestamp(self.result.cohort.holdout_start)).all())
        self.assertFalse(oof["nba_game_id"].isin(self.result.cohort.holdout_ids).any())
        self.assertEqual(oof["nba_game_id"].nunique(), len(oof))

    def test_every_bet_is_tracked(self) -> None:
        for name, bets in self.result.bets.items():
            self.assertEqual(len(bets), len(self.result.oof), name)
            placed = bets[bets["stake"] > 0]
            self.assertTrue((placed["stake"] >= 100).all() and (placed["stake"] <= 1000).all())
            self.assertAlmostEqual(float(bets["profit"].sum()), float(placed["profit"].sum()), places=6)

    def test_two_runs_are_identical(self) -> None:
        again = run_pipeline(FixtureSource(), STRATEGY, self.exp)
        first = json.dumps(self.result.report, sort_keys=True, default=str)
        second = json.dumps(again.report, sort_keys=True, default=str)
        self.assertEqual(first, second)
        pd.testing.assert_frame_equal(self.result.oof, again.oof)

    def test_market_informed_model_does_not_do_worse_than_noise_on_synthetic_data(self) -> None:
        # The synthetic market is informative, so adding it as a feature should land close to the market.
        diff = self.result.report["models"]["logistic_with_market"]["versus_market"]["log_loss_difference"]
        self.assertLess(abs(diff), 0.05)

    def test_holdout_unlock_is_refused_in_phase_0(self) -> None:
        with self.assertRaises(ValueError):
            run_pipeline(FixtureSource(), STRATEGY, self.exp, holdout_unlock="approval-1")

    def test_dry_run_reports_cohort_only(self) -> None:
        result = run_pipeline(FixtureSource(), STRATEGY, self.exp, dry_run=True)
        self.assertEqual(result.status, "dry_run")
        self.assertIsNone(result.oof)
        self.assertTrue(result.cohort.is_consistent())
        self.assertIn("games_kept_by_price_age_limit_minutes", result.report["cohort"])


class GateFailureTests(unittest.TestCase):
    def test_temporal_error_stops_before_training(self) -> None:
        result = run_pipeline(FixtureSource(temporal_errors=["nba.injury_report is not eligible"]), STRATEGY, experiment())
        self.assertEqual(result.status, "gate_failed")
        self.assertNotIn("models", result.report)
        self.assertIn("No models were trained", result.report["verdict_note"])

    def test_future_looking_feature_stops_before_training(self) -> None:
        class Leaky(FixtureSource):
            def feature_rows(self, sql):
                frame = super().feature_rows(sql)
                if "form_win_rate" in frame.columns:
                    truth = self.world["games"].set_index("nba_game_id")["home_win"].astype(float)
                    frame = frame.copy()
                    is_home = (frame["side"] == "home").to_numpy()
                    result = frame["nba_game_id"].map(truth).to_numpy()
                    frame["form_win_rate"] = frame["form_win_rate"].to_numpy() + (result if True else 0) * is_home
                return frame

        result = run_pipeline(Leaky(), STRATEGY, experiment())
        self.assertEqual(result.status, "gate_failed")
        failed = {g.name for g in result.gates if g.failed}
        self.assertIn("point_in_time_recomputation", failed)
        self.assertNotIn("models", result.report)

    def test_source_timestamp_after_cutoff_stops_before_training(self) -> None:
        class LateStamp(FixtureSource):
            def feature_rows(self, sql):
                frame = super().feature_rows(sql)
                if "source_max_ts" in frame.columns and "n_out" in frame.columns:
                    frame = frame.copy()
                    frame["source_max_ts"] = pd.Timestamp("2030-01-01", tz="UTC")
                return frame

        result = run_pipeline(LateStamp(), STRATEGY, experiment())
        self.assertEqual(result.status, "gate_failed")
        self.assertIn("feature_timestamps", {g.name for g in result.gates if g.failed})


if __name__ == "__main__":
    unittest.main()
