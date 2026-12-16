"""Real-data, read-only checks for the research access hardening.

Needs the local ``tradelab`` PostgreSQL. The schedule check also needs the
SHA-256 verified staged Parquet files (otherwise it falls back to GCS and is
skipped when gcloud is unavailable). Nothing is written.
"""

from __future__ import annotations

import sys
import unittest
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from query.research import ResearchCatalog
from query.validation import (
    EXPECTED_AMBIGUOUS_ROWS,
    EXPECTED_ONE_HOUR,
    EXPECTED_SCHEDULE_ROWS,
    EXPECTED_VERIFIED,
    load_schedule,
    validate_crosswalk,
    validate_schedule_rows,
)

SIX_PREGAME_PREDICATE_DATASETS = {
    "nba.schedule", "nba.injury_report", "nba.games", "nba.players", "nba.player_seasons", "nba.team_seasons",
}
PREDICTION_TIME = datetime(2025, 1, 1, tzinfo=timezone.utc)

_SCHEDULE: dict | None = None


def _schedule() -> dict:
    global _SCHEDULE
    if _SCHEDULE is None:
        try:
            _SCHEDULE = load_schedule("auto")
        except Exception as exc:  # noqa: BLE001 - any missing backend skips
            raise unittest.SkipTest(f"schedule source unavailable: {exc}") from None
    return _SCHEDULE


class ScheduleRealDataTests(unittest.TestCase):
    def test_schedule_eastern_dates_match_game_date(self) -> None:
        loaded = _schedule()
        result = validate_schedule_rows(loaded["rows"])
        summary = result["summary"]
        self.assertEqual(summary["rows_checked"], EXPECTED_SCHEDULE_ROWS)
        self.assertEqual(summary["mismatches"], 0, result["mismatch_list"][:5])
        self.assertEqual(summary["nulls"], 0)
        self.assertEqual(summary["invalid"], 0)
        self.assertEqual(summary["matches"], EXPECTED_SCHEDULE_ROWS)
        self.assertGreater(summary["utc_date_differs_from_eastern"], 0)
        self.assertTrue(summary["passed"])
        self.assertTrue(loaded["start_time_parquet_types"])

    def test_every_transition_in_the_schedule_range_has_no_mismatch(self) -> None:
        result = validate_schedule_rows(_schedule()["rows"])
        transitions = {item["date"]: item for item in result["dst_transitions"]}
        for day in ("2023-11-05", "2024-03-10", "2024-11-03", "2025-03-09", "2025-11-02", "2026-03-08"):
            with self.subTest(day=day):
                self.assertGreater(transitions[day]["games_on_date"], 0)
                self.assertEqual(transitions[day]["mismatches_within_one_day"], 0)
        self.assertTrue(all(item["mismatches_within_one_day"] == 0 for item in result["dst_transitions"]))


class CrosswalkRealDataTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        try:
            cls.result = validate_crosswalk(schedule_rows=_schedule()["rows"])
        except unittest.SkipTest:
            try:
                cls.result = validate_crosswalk()
            except Exception as exc:  # noqa: BLE001
                raise unittest.SkipTest(f"PostgreSQL unavailable: {exc}") from None
        except Exception as exc:  # noqa: BLE001
            raise unittest.SkipTest(f"PostgreSQL unavailable: {exc}") from None
        cls.checks = {check["name"]: check for check in cls.result["checks"]}

    def test_all_verified_mappings_satisfy_their_requirements(self) -> None:
        failed = [check for check in self.result["checks"] if not check["passed"]]
        self.assertEqual(failed, [])
        self.assertTrue(self.result["summary"]["passed"])
        self.assertEqual(self.result["summary"]["verified_rows"], EXPECTED_VERIFIED)

    def test_verified_cohort_is_one_to_one(self) -> None:
        observed = self.checks["verified_one_to_one"]["observed"]
        self.assertEqual(observed["rows"], observed["distinct_events"])
        self.assertEqual(observed["rows"], observed["distinct_games"])
        self.assertEqual(observed["duplicate_events"] + observed["duplicate_games"], 0)

    def test_audit_id_matches_the_research_layer(self) -> None:
        research = ResearchCatalog()
        self.assertEqual(self.result["summary"]["audit_id"], research.crosswalk_audit_id)
        self.assertTrue(self.checks["audit_id_consistent"]["passed"])

    def test_actual_tipoff_is_not_manufactured(self) -> None:
        self.assertEqual(self.checks["no_actual_start_time_column"]["observed"], [])

    def test_six_ambiguous_rows_stay_outside_the_verified_cohort(self) -> None:
        check = self.checks["ambiguous_excluded"]
        self.assertTrue(check["passed"])
        self.assertEqual(check["observed"]["rows"], EXPECTED_AMBIGUOUS_ROWS)
        self.assertEqual(check["observed"]["in_verified"], 0)
        research = ResearchCatalog()
        verified = research.get_game_mappings("verified", limit=5000)
        self.assertEqual(verified.row_count, EXPECTED_VERIFIED)
        self.assertTrue(all(row["match_status"] == "high_confidence" for row in verified.rows))
        self.assertTrue(verified.ambiguous_excluded)
        ambiguous = research.get_game_mappings("ambiguous")
        self.assertEqual(ambiguous.row_count, EXPECTED_AMBIGUOUS_ROWS)
        verified_events = {row["polymarket_event_id"] for row in verified.rows}
        self.assertFalse(verified_events & {row["polymarket_event_id"] for row in ambiguous.rows})

    def test_fourteen_one_hour_discrepancies_remain_unresolved(self) -> None:
        check = self.checks["one_hour_discrepancies_unresolved"]
        self.assertTrue(check["passed"])
        self.assertEqual(check["observed"]["rows"], EXPECTED_ONE_HOUR)
        self.assertEqual(check["observed"]["statuses"], {"candidate_unresolved": EXPECTED_ONE_HOUR})
        unresolved = ResearchCatalog().get_game_mappings("unresolved", limit=1000)
        one_hour = [row for row in unresolved.rows if row["start_time_delta_seconds"] is not None and abs(row["start_time_delta_seconds"]) == 3600]
        self.assertEqual(len(one_hour), EXPECTED_ONE_HOUR)
        self.assertTrue(all(row["match_status"] == "candidate_unresolved" and row["start_time_equal"] is False for row in one_hour))

    def test_catalog_surface_is_read_only_and_matches(self) -> None:
        surfaced = ResearchCatalog().validate_crosswalk()
        self.assertEqual(surfaced["summary"]["verified_rows"], EXPECTED_VERIFIED)
        self.assertEqual(surfaced["summary"]["ambiguous_rows"], EXPECTED_AMBIGUOUS_ROWS)
        self.assertEqual(surfaced["summary"]["one_hour_discrepancy_rows"], EXPECTED_ONE_HOUR)
        self.assertTrue(surfaced["summary"]["passed"])


class RegisteredTemporalRuleTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.research = ResearchCatalog()
        try:
            cls.research.list_datasets()
        except Exception as exc:  # noqa: BLE001
            raise unittest.SkipTest(f"PostgreSQL unavailable: {exc}") from None

    def test_six_pregame_predicates_do_not_authorize_pregame_or_live(self) -> None:
        seen = set()
        for name in sorted(SIX_PREGAME_PREDICATE_DATASETS):
            rules = self.research.get_temporal_rules(name)
            pregame = [rule for rule in rules["rules"] if rule["use_name"] == "pregame_prediction"]
            self.assertEqual(len(pregame), 1, name)
            if not pregame[0]["temporal_predicate_satisfiable"]:
                continue
            seen.add(name)
            self.assertEqual(pregame[0]["rule_semantics"], "predicate")
            self.assertFalse(pregame[0]["grants_research_authorization"])
            self.assertFalse(rules["pregame_research_approved"])
            self.assertFalse(rules["live_research_approved"])
            self.assertFalse(rules["authorization"]["pregame"]["authorized"])
            self.assertFalse(rules["authorization"]["live"]["authorized"])
            self.assertTrue(rules["authorization"]["historical"]["authorized"], name)
            for mode in ("pregame", "live"):
                result = self.research.validate_temporal_eligibility([name], PREDICTION_TIME, mode)
                self.assertFalse(result["mode_approved"], (name, mode))
                self.assertFalse(result["authorized"], (name, mode))
                self.assertFalse(result["eligible"], (name, mode))
                self.assertTrue(result["errors"], (name, mode))
        self.assertEqual(seen, SIX_PREGAME_PREDICATE_DATASETS)

    def test_no_dataset_is_approved_for_pregame_or_live(self) -> None:
        for row in self.research.list_datasets(include_aliases=True):
            self.assertIs(row.pregame_research_approved, False, row.name)
            self.assertIs(row.live_research_approved, False, row.name)

    def test_historical_research_is_unchanged(self) -> None:
        result = self.research.validate_temporal_eligibility(["nba.schedule"], PREDICTION_TIME, "historical")
        self.assertTrue(result["mode_approved"])
        self.assertTrue(result["authorized"])
        self.assertTrue(result["eligible"])
        self.assertEqual(result["errors"], [])
        blocked = self.research.validate_temporal_eligibility(["nba.betting_lines"], PREDICTION_TIME, "historical")
        self.assertTrue(blocked["authorized"])
        self.assertFalse(blocked["eligible"])


if __name__ == "__main__":
    unittest.main()
