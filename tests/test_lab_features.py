"""Feature templates, cohort, tiers, and gates on synthetic data (no GCS, no PostgreSQL)."""

from __future__ import annotations

import unittest

import numpy as np
import pandas as pd

from lab import evaluation
from lab.cohort import build_cohort, map_first_outcome, split_holdout
from lab.contracts import ConfidenceTiers, ExperimentSpec, FeatureSpec, ModelSpec, StrategySpec, load_spec
from lab.datasource import dev_cohort_where
from lab.features.registry import REGISTRY, assemble_features, get_template
from lab.gates import gate_feature_timestamps, gate_holdout_isolation, gate_point_in_time_recomputation
from lab.pipeline import build_features
from query.sql_guard import check_sql
from tests.lab_fixtures import FixtureSource, build_world

STRATEGY = StrategySpec(title="fixture strategy", hypothesis="Fixture hypothesis for tests.")


def experiment(**overrides) -> ExperimentSpec:
    base = dict(
        name="fixture-experiment",
        features=[FeatureSpec(template="team_form_rolling", params={"window": 5}),
                  FeatureSpec(template="rest_and_schedule"), FeatureSpec(template="season_to_date_record"),
                  FeatureSpec(template="injury_report_counts")],
        models=[ModelSpec(name="logistic_fundamentals", family="logistic", grid={"C": [0.1, 1.0]}),
                ModelSpec(name="logistic_with_market", family="logistic", include_market_feature=True, grid={"C": [0.1, 1.0]})],
        validation={"min_train_games": 100, "test_fold_days": 30},
        holdout_months=1, trial_budget=10, bootstrap_samples=300,
    )
    base.update(overrides)
    return ExperimentSpec(**base)


class TemplateTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.source = FixtureSource()
        cls.where = "x.nba_game_date < DATE '2025-06-01'"

    def render(self, name: str, params=None) -> str:
        return get_template(name).render(cohort_where=self.where, offset_minutes=120, params=params or {})

    def test_every_template_passes_the_sql_guard(self) -> None:
        for name in REGISTRY:
            self.assertTrue(check_sql(self.render(name)).allowed, name)

    def test_unknown_or_out_of_range_params_are_rejected(self) -> None:
        with self.assertRaises(ValueError):
            get_template("team_form_rolling").resolved_params({"bogus": 1})
        with self.assertRaises(ValueError):
            get_template("team_form_rolling").resolved_params({"window": 1})

    def test_one_row_per_game_and_side(self) -> None:
        for name in REGISTRY:
            frame = self.source.feature_rows(self.render(name))
            self.assertFalse(frame.duplicated(["nba_game_id", "side"]).any(), name)
            self.assertEqual(len(frame), 2 * len(self.source._dev(self.where)), name)

    def test_current_game_never_enters_its_own_features(self) -> None:
        """Changing a game's own result must not change that game's features."""
        base = self.source.feature_rows(self.render("team_form_rolling", {"window": 5}))
        world = build_world()
        gid = "G00200"
        mask = world["logs"]["game_id"] == gid
        world["logs"].loc[mask, "plus_minus"] = 999
        world["logs"].loc[mask, "win"] = ~world["logs"].loc[mask, "win"]
        changed = FixtureSource(world).feature_rows(self.render("team_form_rolling", {"window": 5}))
        row = lambda f: f[f["nba_game_id"] == gid].sort_values("side").reset_index(drop=True)
        pd.testing.assert_frame_equal(row(base), row(changed))
        # A later game does see it.
        # The next game played by the same home team does see the change.
        games = world["games"].set_index("nba_game_id")
        team = games.loc[gid, "home_team_id"]
        nxt = games[(games.index > gid) & ((games["home_team_id"] == team) | (games["away_team_id"] == team))].index[0]
        later = lambda f: f[f["nba_game_id"] == nxt].sort_values("side").reset_index(drop=True)
        self.assertFalse(later(base).equals(later(changed)))

    def test_injury_report_after_cutoff_is_ignored(self) -> None:
        frame = self.source.feature_rows(self.render("injury_report_counts"))
        # The 5-hour-old report lists one OUT per team; the 30-minute-old report lists three but is after the cutoff.
        self.assertTrue((frame["n_out"] == 1).all())
        self.assertTrue((frame["injury_report_available"] == 1).all())

    def test_all_source_timestamps_precede_the_cutoff(self) -> None:
        cohort = build_cohort(self.source, STRATEGY, experiment())
        wide = build_features(self.source, cohort, STRATEGY, experiment())
        result = gate_feature_timestamps(wide, cohort.frame.set_index("nba_game_id")["cutoff_utc"])
        self.assertEqual(result.status, "passed", result.detail)
        self.assertGreater(result.measured["timestamps_checked"], 0)


class GateTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.source = FixtureSource()
        cls.exp = experiment()
        cls.cohort = build_cohort(cls.source, STRATEGY, cls.exp)
        cls.wide = build_features(cls.source, cls.cohort, STRATEGY, cls.exp)

    def test_timestamp_gate_catches_a_feature_built_after_the_cutoff(self) -> None:
        leaky = self.wide.copy()
        cutoffs = self.cohort.frame.set_index("nba_game_id")["cutoff_utc"]
        leaky["src_team_form_rolling_home"] = cutoffs.reindex(leaky["nba_game_id"]).to_numpy() + pd.Timedelta(hours=1)
        self.assertEqual(gate_feature_timestamps(leaky, cutoffs).status, "failed")

    def test_recomputation_gate_passes_honest_features(self) -> None:
        result = gate_point_in_time_recomputation(self.source, self.wide, self.cohort.included, list(self.exp.features), 5, sample_size=25)
        self.assertEqual(result.status, "passed", result.detail)
        self.assertGreater(result.measured["values_compared"], 100)

    def test_recomputation_gate_catches_a_future_looking_feature(self) -> None:
        leaky = self.wide.merge(self.cohort.included[["nba_game_id", "home_win"]], on="nba_game_id")
        leaky["home_form_win_rate"] = leaky["home_form_win_rate"] + leaky["home_win"].astype(float)  # peeks at the result
        leaky = leaky.drop(columns=["home_win"])
        result = gate_point_in_time_recomputation(self.source, leaky, self.cohort.included, list(self.exp.features), 5, sample_size=40)
        self.assertEqual(result.status, "failed")
        self.assertGreater(result.measured["mismatches"], 0)

    def test_holdout_gate(self) -> None:
        holdout_id = next(iter(self.cohort.holdout_ids))
        dev = self.cohort.included
        ok = gate_holdout_isolation(self.cohort.holdout_ids, self.cohort.holdout_start, {"training": dev, "evaluation": dev})
        self.assertEqual(ok.status, "passed")
        leaked = dev.head(3).copy()
        leaked.loc[leaked.index[0], "nba_game_id"] = holdout_id
        bad = gate_holdout_isolation(self.cohort.holdout_ids, self.cohort.holdout_start, {"training": leaked})
        self.assertEqual(bad.status, "failed")


class CohortTests(unittest.TestCase):
    def test_counts_reconcile_and_holdout_is_the_tail(self) -> None:
        source = FixtureSource()
        cohort = build_cohort(source, STRATEGY, experiment())
        self.assertTrue(cohort.is_consistent())
        self.assertEqual(cohort.reconciliation()["total_verified"], len(source.world["games"]))
        self.assertGreater(cohort.holdout_games, 0)
        dev_dates = pd.to_datetime(cohort.frame["game_date"])
        self.assertTrue((dev_dates < pd.Timestamp(cohort.holdout_start)).all())

    def test_market_probability_is_flipped_when_first_outcome_is_the_away_team(self) -> None:
        source = FixtureSource()
        cohort = build_cohort(source, STRATEGY, experiment())
        frame = cohort.included.set_index("nba_game_id")
        truth = source.world["games"].set_index("nba_game_id")["market_home_prob_true"]
        np.testing.assert_allclose(frame["market_home_prob"], truth.reindex(frame.index))
        self.assertEqual(set(frame["first_outcome_side"]), {"home", "away"})

    def test_ambiguous_mapping_and_stale_price_are_excluded_and_counted(self) -> None:
        class Messy(FixtureSource):
            def moneyline_markets(self, where):
                frame = super().moneyline_markets(where)
                frame.at[0, "outcomes"] = ["Unknown Club", "Other Club"]
                extra = frame.iloc[[1]].copy()
                return pd.concat([frame, extra], ignore_index=True)  # game 2 now has two markets

            def last_prices(self, where, offset, months):
                frame = super().last_prices(where, offset, months)
                frame.loc[frame.index[2], "price_ts"] -= pd.Timedelta(hours=5)  # older than the limit
                return frame.drop(frame.index[3])  # no print for one game

        cohort = build_cohort(Messy(), STRATEGY, experiment())
        self.assertEqual(cohort.exclusions.get("ambiguous_outcome_mapping"), 1)
        self.assertEqual(cohort.exclusions.get("multiple_moneyline_markets"), 1)
        self.assertEqual(cohort.exclusions.get("stale_price"), 1)
        self.assertEqual(cohort.exclusions.get("no_price_in_lookback"), 1)
        self.assertTrue(cohort.is_consistent())

    def test_outcome_mapping_helper(self) -> None:
        names = {"1": "Phoenix Suns", "2": "Milwaukee Bucks", "3": "Philadelphia 76ers", "4": "Portland Trail Blazers"}
        self.assertEqual(map_first_outcome(["Suns", "Bucks"], "1", "2", names), "home")
        self.assertEqual(map_first_outcome(["Bucks", "Suns"], "1", "2", names), "away")
        self.assertEqual(map_first_outcome(["76ers", "Trail Blazers"], "4", "3", names), "away")
        self.assertIsNone(map_first_outcome(["Suns", "Suns"], "1", "2", names))
        self.assertIsNone(map_first_outcome(["Lakers", "Bucks"], "1", "2", names))

    def test_holdout_boundary(self) -> None:
        games = pd.DataFrame({"game_date": pd.to_datetime(["2026-01-01", "2026-04-30", "2026-05-14", "2026-05-15", "2026-10-14"])})
        dev, holdout, boundary = split_holdout(games, 5)
        self.assertEqual(boundary, "2026-05-15")
        self.assertEqual(len(dev), 3)
        self.assertEqual(len(holdout), 2)
        self.assertEqual(dev_cohort_where(boundary), "x.nba_game_date < DATE '2026-05-15'")


class TierAndMetricTests(unittest.TestCase):
    tiers = ConfidenceTiers()

    def test_tier_assignment_and_stakes(self) -> None:
        self.assertEqual(evaluation.tier_for_edge(0.02, self.tiers), ("none", 0.0))
        self.assertEqual(evaluation.tier_for_edge(0.03, self.tiers), ("low", 100.0))
        self.assertEqual(evaluation.tier_for_edge(0.04, self.tiers), ("low", 150.0))
        self.assertEqual(evaluation.tier_for_edge(0.05, self.tiers), ("medium", 500.0))
        tier, stake = evaluation.tier_for_edge(0.065, self.tiers)
        self.assertEqual(tier, "medium")
        self.assertAlmostEqual(stake, 625.0)
        self.assertEqual(evaluation.tier_for_edge(0.08, self.tiers), ("high", 1000.0))
        self.assertEqual(evaluation.tier_for_edge(0.30, self.tiers), ("high", 1000.0))

    def test_payout_math(self) -> None:
        self.assertAlmostEqual(evaluation.profit_for_bet(1000, 0.40, True), 1500.0)
        self.assertAlmostEqual(evaluation.profit_for_bet(1000, 0.40, False), -1000.0)
        self.assertAlmostEqual(evaluation.profit_for_bet(500, 0.50, True), 500.0)

    def test_build_bets_and_tier_stats_hand_computed(self) -> None:
        start = pd.Timestamp("2025-01-01", tz="UTC")
        oof = pd.DataFrame({
            "nba_game_id": ["a", "b", "c", "d", "e"],
            "scheduled_start_utc": [start + pd.Timedelta(days=i) for i in range(5)],
            "market_home_prob": [0.40, 0.60, 0.50, 0.50, 0.50],
            "model_p": [0.50, 0.50, 0.58, 0.54, 0.505],
            "home_win": [True, False, True, False, True],
        })
        bets = evaluation.build_bets(oof, "model_p", self.tiers)
        by = bets.set_index("nba_game_id")
        # a: edge 0.10 home at 0.40, high, wins: +1500
        self.assertEqual((by.loc["a", "tier"], by.loc["a", "side"]), ("high", "home"))
        self.assertAlmostEqual(by.loc["a", "profit"], 1500.0)
        # b: model 0.50 vs market 0.60, bet away at 0.40, edge 0.10, high; home lost so away won: +1500
        self.assertEqual((by.loc["b", "tier"], by.loc["b", "side"]), ("high", "away"))
        self.assertAlmostEqual(by.loc["b", "price"], 0.40)
        self.assertAlmostEqual(by.loc["b", "profit"], 1500.0)
        # c: edge 0.08 high home at 0.50 wins: +1000. d: edge 0.04 low home at 0.5, loses: -150. e: edge 0.005 no bet.
        self.assertAlmostEqual(by.loc["c", "profit"], 1000.0)
        self.assertAlmostEqual(by.loc["d", "stake"], 150.0)
        self.assertAlmostEqual(by.loc["d", "profit"], -150.0)
        self.assertEqual(by.loc["e", "tier"], "none")
        stats = evaluation.tier_stats(bets, 200, 1)
        self.assertEqual(stats["high"]["bets"], 3)
        self.assertEqual(stats["high"]["wins"], 3)
        self.assertAlmostEqual(stats["high"]["roi"], 4000.0 / 3000.0)
        self.assertEqual(stats["low"]["losses"], 1)
        self.assertEqual(stats["low"]["longest_losing_streak"], 1)
        self.assertAlmostEqual(stats["low"]["max_drawdown"], 150.0)
        self.assertEqual(stats["all_bets"]["bets"], 4)
        self.assertIsNone(stats["tier_order_holds"])  # no medium bets

    def test_losing_streak_and_drawdown(self) -> None:
        self.assertEqual(evaluation._longest_losing_streak([True, False, False, True, False]), 2)
        self.assertAlmostEqual(evaluation._max_drawdown(np.array([100.0, -50.0, -80.0, 200.0])), 130.0)

    def test_calibration_and_loss(self) -> None:
        y = np.array([1, 0, 1, 0])
        table, ece = evaluation.calibration_table(y, np.array([0.9, 0.1, 0.9, 0.1]), bins=10)
        self.assertEqual(sum(row["games"] for row in table), 4)
        self.assertAlmostEqual(ece, 0.1)
        self.assertAlmostEqual(float(evaluation.log_loss_values([1], [0.5])[0]), np.log(2))
        self.assertAlmostEqual(evaluation.american_to_probability(-200), 2 / 3)
        self.assertAlmostEqual(evaluation.american_to_probability(150), 0.4)


class ContractTests(unittest.TestCase):
    def test_hash_is_stable_and_sensitive(self) -> None:
        self.assertEqual(experiment().spec_hash, experiment().spec_hash)
        self.assertNotEqual(experiment().spec_hash, experiment(seed=1).spec_hash)

    def test_trial_budget_enforced(self) -> None:
        with self.assertRaises(ValueError):
            experiment(trial_budget=2)

    def test_non_historical_mode_rejected(self) -> None:
        with self.assertRaises(ValueError):
            StrategySpec(title="x" * 5, hypothesis="y" * 12, research_mode="pregame")  # type: ignore[arg-type]

    def test_tier_ordering_validated(self) -> None:
        with self.assertRaises(ValueError):
            ConfidenceTiers(low_edge=0.06, medium_edge=0.05, high_edge=0.08)

    def test_pilot_spec_loads(self) -> None:
        strategy, exp = load_spec("lab/specs/pilot_moneyline_2h.json")
        self.assertEqual(exp.trial_count, 3 + 3 + 4)
        self.assertEqual(strategy.prediction_offset_minutes, 120)


if __name__ == "__main__":
    unittest.main()
