"""Research access hardening: Eastern-date fixtures and the authorization model.

Deterministic fixtures only. No PostgreSQL, GCS, or Parquet is read here. The
real-data counterparts are in ``test_research_hardening_live.py``.
"""

from __future__ import annotations

import sys
import unittest
from datetime import date, datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from query import temporal
from query.research import ResearchCatalog, ResearchModeError
from query.temporal import (
    GLOBAL_MODE_APPROVALS,
    assess_dataset,
    assess_request,
    authorize_research,
    label_rule,
)
from query.validation import (
    INVALID_NAIVE,
    INVALID_UNPARSEABLE,
    NULL,
    check_schedule_row,
    dst_transition_dates,
    eastern_date,
    parse_scheduled_instant,
    validate_schedule_rows,
)

UTC = timezone.utc

# (game_id, game_date, start_time UTC instant, local clock label, DST note)
# Every start is a scheduled Eastern tip written as a UTC instant, as in the publisher file.
DST_FIXTURES = [
    # Fall back 2023-11-05 (EDT -> EST). 2023-11-04 is still EDT.
    ("f2023a", "2023-11-04", datetime(2023, 11, 4, 23, 30, tzinfo=UTC), "19:30 EDT"),
    ("f2023b", "2023-11-04", datetime(2023, 11, 5, 2, 30, tzinfo=UTC), "22:30 EDT, UTC date is the next day"),
    ("f2023c", "2023-11-05", datetime(2023, 11, 5, 18, 0, tzinfo=UTC), "13:00 EST"),
    ("f2023d", "2023-11-05", datetime(2023, 11, 6, 0, 0, tzinfo=UTC), "19:00 EST, UTC date is the next day"),
    ("f2023e", "2023-11-05", datetime(2023, 11, 6, 3, 30, tzinfo=UTC), "22:30 EST, UTC date is the next day"),
    # Spring forward 2024-03-10 (EST -> EDT).
    ("s2024a", "2024-03-09", datetime(2024, 3, 10, 0, 30, tzinfo=UTC), "19:30 EST, UTC date is the next day"),
    ("s2024b", "2024-03-10", datetime(2024, 3, 10, 19, 0, tzinfo=UTC), "15:00 EDT"),
    ("s2024c", "2024-03-10", datetime(2024, 3, 11, 2, 0, tzinfo=UTC), "22:00 EDT, UTC date is the next day"),
    # Fall back 2024-11-03.
    ("f2024a", "2024-11-02", datetime(2024, 11, 3, 1, 0, tzinfo=UTC), "21:00 EDT, UTC date is the next day"),
    ("f2024b", "2024-11-03", datetime(2024, 11, 3, 20, 30, tzinfo=UTC), "15:30 EST"),
    ("f2024c", "2024-11-03", datetime(2024, 11, 4, 0, 30, tzinfo=UTC), "19:30 EST, UTC date is the next day"),
    # Spring forward 2025-03-09.
    ("s2025a", "2025-03-08", datetime(2025, 3, 9, 0, 0, tzinfo=UTC), "19:00 EST, UTC date is the next day"),
    ("s2025b", "2025-03-09", datetime(2025, 3, 9, 17, 0, tzinfo=UTC), "13:00 EDT"),
    ("s2025c", "2025-03-09", datetime(2025, 3, 10, 1, 30, tzinfo=UTC), "21:30 EDT, UTC date is the next day"),
    # Fall back 2025-11-02.
    ("f2025a", "2025-11-01", datetime(2025, 11, 2, 2, 0, tzinfo=UTC), "22:00 EDT, UTC date is the next day"),
    ("f2025b", "2025-11-02", datetime(2025, 11, 2, 20, 30, tzinfo=UTC), "15:30 EST"),
    ("f2025c", "2025-11-02", datetime(2025, 11, 3, 2, 30, tzinfo=UTC), "21:30 EST, UTC date is the next day"),
]


def _rows(fixtures):
    return [{"game_id": key, "game_date": game_date, "start_time": instant} for key, game_date, instant, _ in fixtures]


class EasternDateTests(unittest.TestCase):
    def test_est_and_edt_offsets_convert_before_taking_the_date(self) -> None:
        est = datetime(2024, 1, 15, 3, 30, tzinfo=UTC)  # 22:30 EST on Jan 14
        edt = datetime(2024, 7, 15, 3, 30, tzinfo=UTC)  # 23:30 EDT on Jul 14
        self.assertEqual(eastern_date(est), date(2024, 1, 14))
        self.assertEqual(eastern_date(edt), date(2024, 7, 14))
        self.assertEqual(est.astimezone(UTC).date(), date(2024, 1, 15))
        # The same wall instant of day, 04:30 UTC, is still the previous Eastern date in both seasons.
        self.assertEqual(eastern_date(datetime(2024, 1, 15, 4, 30, tzinfo=UTC)), date(2024, 1, 14))
        self.assertEqual(eastern_date(datetime(2024, 7, 15, 4, 30, tzinfo=UTC)), date(2024, 7, 15))

    def test_dst_transition_dates_cover_both_changes_every_year(self) -> None:
        found = {item["date"]: item["kind"] for item in dst_transition_dates(2023, 2026)}
        self.assertEqual(found["2023-11-05"], "fall_back")
        self.assertEqual(found["2024-03-10"], "spring_forward")
        self.assertEqual(found["2024-11-03"], "fall_back")
        self.assertEqual(found["2025-03-09"], "spring_forward")
        self.assertEqual(found["2025-11-02"], "fall_back")
        self.assertEqual(found["2026-03-08"], "spring_forward")
        self.assertEqual(len(found), 8)

    def test_all_dst_fixtures_match_the_eastern_game_date(self) -> None:
        result = validate_schedule_rows(_rows(DST_FIXTURES), expected_rows=None)
        summary = result["summary"]
        self.assertEqual(summary["rows_checked"], len(DST_FIXTURES))
        self.assertEqual(summary["matches"], len(DST_FIXTURES))
        self.assertEqual(summary["mismatches"], 0)
        self.assertEqual(summary["nulls"], 0)
        self.assertEqual(summary["invalid"], 0)
        self.assertTrue(summary["passed"])
        self.assertEqual(result["mismatch_list"], [])
        # Both offsets appear: the fixtures span EST and EDT.
        self.assertEqual(set(summary["offset_rows"]), {"EST", "EDT"})
        self.assertGreater(summary["utc_date_differs_from_eastern"], 0)

    def test_each_fixture_individually_on_the_transition_dates(self) -> None:
        for key, game_date, instant, label in DST_FIXTURES:
            with self.subTest(game=key, local=label):
                item = check_schedule_row(key, game_date, instant)
                self.assertEqual(item["status"], "match")
                self.assertEqual(item["eastern_date"], game_date)
                expects_utc_difference = "UTC date" in label
                self.assertEqual(item["utc_date_differs_from_eastern"], expects_utc_difference)

    def test_transition_dates_are_counted_inside_and_near(self) -> None:
        summary = validate_schedule_rows(_rows(DST_FIXTURES), expected_rows=None)["summary"]
        self.assertEqual(summary["dst_transitions_in_range"], 6)  # 2023-03 through 2025-11
        # games dated on a transition day: 2023-11-05 (3), 2024-03-10 (2), 2024-11-03 (2), 2025-03-09 (2), 2025-11-02 (2)
        self.assertEqual(summary["rows_on_dst_transition_dates"], 11)
        self.assertEqual(summary["rows_within_one_day_of_dst_transition"], len(DST_FIXTURES))

    def test_utc_date_is_never_substituted_for_the_eastern_date(self) -> None:
        # A 22:00 EDT tip is 02:00 UTC the next day. A game_date equal to the UTC date is a mismatch.
        instant = datetime(2024, 3, 11, 2, 0, tzinfo=UTC)
        correct = check_schedule_row("g", "2024-03-10", instant)
        utc_style = check_schedule_row("g", "2024-03-11", instant)
        self.assertEqual(correct["status"], "match")
        self.assertEqual(utc_style["status"], "mismatch")
        self.assertEqual(utc_style["utc_date"], "2024-03-11")
        self.assertEqual(utc_style["eastern_date"], "2024-03-10")

    def test_one_hour_shift_across_a_transition_is_caught(self) -> None:
        # 23:30 EST scheduled tip shifted one hour later crosses Eastern midnight.
        good = datetime(2023, 11, 6, 4, 30, tzinfo=UTC)  # 23:30 EST Nov 5
        shifted = datetime(2023, 11, 6, 5, 30, tzinfo=UTC)  # 00:30 EST Nov 6
        self.assertEqual(check_schedule_row("g", "2023-11-05", good)["status"], "match")
        self.assertEqual(check_schedule_row("g", "2023-11-05", shifted)["status"], "mismatch")

    def test_nulls_and_invalid_representations_are_not_guessed(self) -> None:
        self.assertEqual(parse_scheduled_instant(None)[0], NULL)
        self.assertEqual(parse_scheduled_instant("")[0], NULL)
        self.assertEqual(parse_scheduled_instant(datetime(2024, 3, 10, 19, 0))[0], INVALID_NAIVE)
        self.assertEqual(parse_scheduled_instant("2024-03-10 19:00:00")[0], INVALID_NAIVE)
        self.assertEqual(parse_scheduled_instant("not a time")[0], INVALID_UNPARSEABLE)
        self.assertEqual(parse_scheduled_instant("2024-03-10T19:00:00Z")[0], "ok")
        self.assertEqual(parse_scheduled_instant("2024-03-10 19:00:00+00")[0], "ok")
        rows = [
            {"game_id": "n", "game_date": "2024-03-10", "start_time": None},
            {"game_id": "v", "game_date": "2024-03-10", "start_time": datetime(2024, 3, 10, 19, 0)},
            {"game_id": "u", "game_date": "2024-03-10", "start_time": "garbage"},
            {"game_id": "g", "game_date": "2024-03-10", "start_time": datetime(2024, 3, 10, 19, 0, tzinfo=UTC)},
        ]
        summary = validate_schedule_rows(rows, expected_rows=None)["summary"]
        self.assertEqual((summary["nulls"], summary["invalid"], summary["matches"], summary["mismatches"]), (1, 2, 1, 0))
        self.assertFalse(summary["passed"])

    def test_original_values_are_preserved(self) -> None:
        original = datetime(2024, 3, 11, 2, 0, tzinfo=UTC)
        rows = [{"game_id": "g", "game_date": "2024-03-10", "start_time": original}]
        before = dict(rows[0])
        validate_schedule_rows(rows, expected_rows=None)
        self.assertEqual(rows[0], before)
        self.assertIs(rows[0]["start_time"], original)
        self.assertEqual(original, datetime(2024, 3, 11, 2, 0, tzinfo=UTC))


# --- authorization model ---------------------------------------------------------------------

PREGAME_RULE = {
    "use_name": "pregame_prediction",
    "allowed": True,
    "predicate_sql": "report_time < prediction_timestamp",
    "lag_rule": "Publication time.",
}
LIVE_RULE = {"use_name": "live_prediction", "allowed": True, "predicate_sql": "x", "lag_rule": "live"}
HISTORICAL_RULE = {
    "use_name": "historical_performance",
    "allowed": True,
    "predicate_sql": "game_date < prediction_date",
    "lag_rule": "Earlier games only.",
}


def _dataset(**overrides):
    record = {
        "name": "nba.schedule",
        "kind": "physical",
        "temporal_eligibility": "scheduled_tip_not_actual",
        "historically_research_approved": True,
        "pregame_research_approved": False,
        "live_research_approved": False,
        "validation_status": "pass",
        "rules": [HISTORICAL_RULE, PREGAME_RULE, LIVE_RULE],
        "columns": [],
    }
    record.update(overrides)
    return record


PREDICTION_TIME = datetime(2025, 1, 1, tzinfo=UTC)


class AuthorizationTests(unittest.TestCase):
    def test_global_defaults_are_historical_only(self) -> None:
        self.assertEqual(GLOBAL_MODE_APPROVALS, {"historical": True, "pregame": False, "live": False})
        self.assertEqual(temporal.APPROVED_RESEARCH_MODES, frozenset({"historical"}))

    def test_rule_allowed_true_does_not_authorize_pregame_or_live(self) -> None:
        for mode in ("pregame", "live"):
            with self.subTest(mode=mode):
                result = assess_dataset(_dataset(), prediction_time=PREDICTION_TIME, research_mode=mode)
                self.assertFalse(result["authorized"])
                self.assertFalse(result["mode_approved"])
                self.assertFalse(result["global_mode_approved"])
                self.assertFalse(result["feature_eligible"])
                self.assertTrue(result["errors"])
                self.assertTrue(result["rule"]["temporal_predicate_satisfiable"])
                self.assertEqual(result["rule"]["rule_semantics"], "predicate")
                self.assertFalse(result["rule"]["grants_research_authorization"])
                request = assess_request([_dataset()], prediction_time=PREDICTION_TIME, research_mode=mode)
                self.assertFalse(request["authorized"])
                self.assertFalse(request["eligible"])
                self.assertFalse(request["mode_approved"])

    def test_global_approval_without_dataset_approval_does_not_authorize(self) -> None:
        approvals = {"historical": True, "pregame": True, "live": True}
        for mode in ("pregame", "live"):
            with self.subTest(mode=mode):
                result = assess_dataset(
                    _dataset(), prediction_time=PREDICTION_TIME, research_mode=mode, mode_approvals=approvals
                )
                self.assertTrue(result["global_mode_approved"])
                self.assertFalse(result["dataset_research_approved"])
                self.assertFalse(result["authorized"])
                self.assertFalse(result["feature_eligible"])
                self.assertTrue(any("research-approved" in error for error in result["errors"]))
                request = assess_request(
                    [_dataset()], prediction_time=PREDICTION_TIME, research_mode=mode, mode_approvals=approvals
                )
                self.assertTrue(request["mode_approved"])
                self.assertFalse(request["authorized"])
                self.assertFalse(request["eligible"])

    def test_dataset_approval_without_global_approval_does_not_authorize(self) -> None:
        dataset = _dataset(pregame_research_approved=True, live_research_approved=True)
        for mode in ("pregame", "live"):
            with self.subTest(mode=mode):
                result = assess_dataset(dataset, prediction_time=PREDICTION_TIME, research_mode=mode)
                self.assertTrue(result["dataset_research_approved"])
                self.assertFalse(result["global_mode_approved"])
                self.assertFalse(result["authorized"])
                self.assertFalse(result["feature_eligible"])

    def test_authorization_needs_both_and_ignores_rules(self) -> None:
        both = _dataset(pregame_research_approved=True)
        approvals = {"historical": True, "pregame": True, "live": False}
        self.assertTrue(authorize_research("pregame", both, approvals)["authorized"])
        self.assertFalse(authorize_research("live", both, approvals)["authorized"])
        # A false predicate bit does not revoke authorization, and a true bit does not grant it.
        no_rules = _dataset(pregame_research_approved=True, rules=[])
        self.assertTrue(authorize_research("pregame", no_rules, approvals)["authorized"])
        self.assertFalse(authorize_research("pregame", _dataset(rules=[PREGAME_RULE]))["authorized"])
        result = assess_dataset(
            _dataset(pregame_research_approved=True, rules=[{**PREGAME_RULE, "allowed": False}]),
            prediction_time=PREDICTION_TIME, research_mode="pregame", mode_approvals=approvals,
        )
        self.assertTrue(result["authorized"])
        self.assertFalse(result["feature_eligible"])  # the predicate is a separate question
        self.assertFalse(authorize_research("unknown", both, approvals)["authorized"])

    def test_historical_behavior_is_unchanged(self) -> None:
        result = assess_dataset(_dataset(), prediction_time=PREDICTION_TIME, research_mode="historical")
        self.assertTrue(result["authorized"])
        self.assertTrue(result["mode_approved"])
        self.assertTrue(result["feature_eligible"])
        self.assertTrue(result["conditional"])
        self.assertEqual(result["errors"], [])
        unapproved = assess_dataset(
            _dataset(historically_research_approved=False, validation_status="blocked"),
            prediction_time=PREDICTION_TIME, research_mode="historical",
        )
        self.assertFalse(unapproved["authorized"])
        self.assertFalse(unapproved["mode_approved"])
        self.assertTrue(any("not historically research-approved" in error for error in unapproved["errors"]))
        request = assess_request([_dataset()], prediction_time=PREDICTION_TIME, research_mode="historical")
        self.assertTrue(request["authorized"])
        self.assertTrue(request["eligible"])
        self.assertTrue(request["mode_approved"])

    def test_global_mode_approval_cannot_rescue_an_unapproved_dataset_in_historical_mode(self) -> None:
        result = assess_dataset(
            _dataset(historically_research_approved=False), prediction_time=PREDICTION_TIME, research_mode="historical"
        )
        self.assertFalse(result["authorized"])
        self.assertFalse(result["feature_eligible"])

    def test_label_rule_marks_predicate_and_does_not_mutate(self) -> None:
        stored = dict(PREGAME_RULE)
        labeled = label_rule(stored)
        self.assertEqual(stored, PREGAME_RULE)
        self.assertTrue(labeled["temporal_predicate_satisfiable"])
        self.assertEqual(labeled["rule_semantics"], "predicate")
        self.assertFalse(labeled["grants_research_authorization"])
        self.assertTrue(labeled["allowed"])

    def test_query_refuses_pregame_and_live_before_any_scan(self) -> None:
        research = ResearchCatalog()
        for mode in ("pregame", "live"):
            with self.subTest(mode=mode):
                with self.assertRaises(ResearchModeError) as caught:
                    research.query("SELECT 1", research_mode=mode)
                self.assertFalse(caught.exception.assessment["authorized"])


if __name__ == "__main__":
    unittest.main()
