"""NBA lake rules that do not need a full download."""

from __future__ import annotations

import sys
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from ingestion.nba.crosswalk import build_crosswalk, reconcile
from ingestion.nba.spec import CROSSWALK_RECONCILIATION
from ingestion.nba.validate import _referential, crosswalk_is_reconciled, _crosswalk
from ingestion.nba.curated import curate_table
from ingestion.nba.lake import decide_upload
from ingestion.nba.spec import (
    LICENSE_STATUS,
    canonical_pin_bytes,
    curated_revision_id,
    season_label,
    source_revision_id,
)

MIGRATION = ROOT / "db" / "migrations" / "004_nba_catalog_metadata.sql"


class NbaRulesTest(unittest.TestCase):
    def test_season_label_keeps_the_end_year_encoding(self) -> None:
        self.assertEqual(season_label(2026), "2025-26")
        self.assertEqual(season_label(2000), "1999-00")

    def test_pin_is_stable_and_includes_file_checksums(self) -> None:
        files = [
            {"url": "https://example.test/b.parquet", "sha256": "b" * 64, "byte_size": 2, "etag": "\"b\""},
            {"url": "https://example.test/a.parquet", "sha256": "a" * 64, "byte_size": 1, "etag": "\"a\""},
        ]
        first = canonical_pin_bytes("abc", "meta", "duck", files)
        second = canonical_pin_bytes("abc", "meta", "duck", list(reversed(files)))
        self.assertEqual(first, second)
        self.assertEqual(source_revision_id(first), source_revision_id(second))
        changed = canonical_pin_bytes("abc", "meta", "duck", [{**files[0], "sha256": "c" * 64}])
        self.assertNotEqual(source_revision_id(first), source_revision_id(changed))

    def test_curated_revision_depends_on_the_source_revision(self) -> None:
        self.assertNotEqual(curated_revision_id("a" * 64), curated_revision_id("b" * 64))

    def test_upload_reuses_only_an_exact_match(self) -> None:
        self.assertEqual(decide_upload(None, 10, "md5"), "upload")
        self.assertEqual(decide_upload({"size": 10, "md5_hash": "md5"}, 10, "md5"), "reuse")
        self.assertEqual(decide_upload({"size": 11, "md5_hash": "md5"}, 10, "md5"), "refuse")
        self.assertEqual(decide_upload({"size": 10, "md5_hash": "other"}, 10, "md5"), "refuse")
        self.assertEqual(decide_upload({"size": 10}, 10, "md5"), "refuse")

    def test_curated_preserves_nulls_identifiers_and_game_clock(self) -> None:
        table = pa.table({
            "season": pa.array([2026, None], type=pa.int32()),
            "game_id": pa.array(["0022400061", "0011600008"]),
            "player_id": pa.array(["1629027", None]),
            "time": pa.array([2880.0, None]),
            "status": pa.array(["Out", None]),
            "pts": pa.array([23, None], type=pa.int32()),
        })
        curated = curate_table(table, "game_events", "rev", "raw/nba/game_events/data.parquet")
        self.assertEqual(curated.column("game_id").to_pylist(), ["0022400061", "0011600008"])
        self.assertEqual(curated.column("player_id").to_pylist(), ["1629027", None])
        self.assertEqual(curated.column("pts").to_pylist(), [23, None])
        self.assertEqual(curated.column("time").to_pylist(), [2880.0, None])
        self.assertEqual(curated.column("game_clock_elapsed_seconds").to_pylist(), [2880.0, None])
        self.assertNotIn("timestamp", str(curated.schema.field("game_clock_elapsed_seconds").type).lower())
        self.assertEqual(curated.column("season_label").to_pylist()[1], None)
        self.assertEqual(curated.column("season_end_year").to_pylist(), [2026, None])
        self.assertEqual(curated.num_rows, 2)

    def test_injury_status_does_not_treat_null_as_available(self) -> None:
        table = pa.table({
            "season": pa.array([2026], type=pa.int32()),
            "status": pa.array([None], type=pa.string()),
            "report_time": pa.array([datetime(2025, 12, 25, 3, 15, tzinfo=timezone.utc)]),
        })
        curated = curate_table(table, "injury_report", "rev", "injury")
        self.assertIsNone(curated.column("canonical_availability_status").to_pylist()[0])
        self.assertEqual(curated.column("published_at_utc").to_pylist(), curated.column("report_time").to_pylist())

    def test_rotations_do_not_collapse_two_clocks_into_utc(self) -> None:
        table = pa.table({
            "season": pa.array([2026], type=pa.int32()),
            "in_time": pa.array([0.0]),
            "out_time": pa.array([720.0]),
        })
        curated = curate_table(table, "game_rotations", "rev", "rotations")
        self.assertNotIn("game_clock_elapsed_seconds", curated.column_names)
        self.assertNotIn("scheduled_start_utc", curated.column_names)
        self.assertEqual(curated.column("in_time").to_pylist(), [0.0])
        self.assertEqual(curated.column("out_time").to_pylist(), [720.0])

    def test_crosswalk_keeps_the_two_2733_sets_distinct(self) -> None:
        tip = datetime(2024, 10, 22, 23, 30, tzinfo=timezone.utc)
        later = datetime(2024, 10, 23, 2, 0, tzinfo=timezone.utc)
        outside = datetime(2026, 10, 20, 23, 30, tzinfo=timezone.utc)
        schedule = [
            {"season": 2025, "game_id": "0022400061", "game_date": "2024-10-22", "start_time": tip, "game_type": "regular_season", "home_team_id": "1610612738", "away_team_id": "1610612752", "neutral_site": False},
            {"season": 2025, "game_id": "0022400062", "game_date": "2024-10-22", "start_time": later, "game_type": "regular_season", "home_team_id": "1610612747", "away_team_id": "1610612750", "neutral_site": False},
            {"season": 2027, "game_id": "0022600001", "game_date": "2026-10-20", "start_time": outside, "game_type": "regular_season", "home_team_id": "1610612738", "away_team_id": "1610612752", "neutral_site": False},
        ]
        teams = [
            {"season": 2025, "team_id": "1610612738", "nba_abbrev": "BOS", "full_name": "Boston Celtics", "is_nba": True},
            {"season": 2025, "team_id": "1610612752", "nba_abbrev": "NYK", "full_name": "New York Knicks", "is_nba": True},
            {"season": 2025, "team_id": "1610612747", "nba_abbrev": "LAL", "full_name": "Los Angeles Lakers", "is_nba": True},
            {"season": 2025, "team_id": "1610612750", "nba_abbrev": "MIN", "full_name": "Minnesota Timberwolves", "is_nba": True},
            {"season": 2027, "team_id": "1610612738", "nba_abbrev": "BOS", "full_name": "Boston Celtics", "is_nba": True},
            {"season": 2027, "team_id": "1610612752", "nba_abbrev": "NYK", "full_name": "New York Knicks", "is_nba": True},
        ]
        events = [
            {"event_id": "a", "slug": "nba-nyk-bos-2024-10-22", "title": "Knicks vs. Celtics", "is_game": True, "game_start_time": "2024-10-22 23:30:00+00", "game_start_time_utc": tip, "season": "2024-25"},
            {"event_id": "b", "slug": "nba-min-lal-2024-10-22", "title": "Timberwolves vs. Lakers", "is_game": True, "game_start_time": "2024-10-23 01:00:00+00", "game_start_time_utc": datetime(2024, 10, 23, 1, 0, tzinfo=timezone.utc), "season": "2024-25"},
            {"event_id": "c", "slug": "nba-nyk-bos-2026-10-20", "title": "Knicks vs. Celtics", "is_game": True, "game_start_time": "2026-10-20 23:30:00+00", "game_start_time_utc": outside, "season": "2026-27"},
        ]
        rows, summary = build_crosswalk(schedule, teams, events, [])
        self.assertEqual(summary["set_a_in_window_pair_slug"], 2)
        self.assertEqual(summary["set_b_exact_scheduled_start"], 2)
        self.assertEqual(summary["only_a"], 1)
        self.assertEqual(summary["only_b"], 1)
        self.assertEqual(summary["intersection"], 1)
        high = [row for row in rows if row["match_status"] == "high_confidence"]
        self.assertEqual({row["polymarket_event_id"] for row in high}, {"a", "c"})
        self.assertNotIn("b", {row["polymarket_event_id"] for row in high})

    def test_ambiguous_and_manual_matches_stay_out_of_high_confidence(self) -> None:
        tip = datetime(2024, 12, 18, 1, 30, tzinfo=timezone.utc)
        schedule = [
            {"season": 2025, "game_id": "0022400001", "game_date": "2024-12-17", "start_time": tip, "game_type": "regular_season", "home_team_id": "1", "away_team_id": "2", "neutral_site": False},
            {"season": 2025, "game_id": "0022400002", "game_date": "2024-12-17", "start_time": tip, "game_type": "regular_season", "home_team_id": "2", "away_team_id": "1", "neutral_site": False},
            {"season": 2025, "game_id": "0062400001", "game_date": "2024-12-17", "start_time": tip, "game_type": "cup_final", "home_team_id": "3", "away_team_id": "4", "neutral_site": True},
        ]
        teams = [
            {"season": 2025, "team_id": "1", "nba_abbrev": "BOS", "full_name": "Boston Celtics", "is_nba": True},
            {"season": 2025, "team_id": "2", "nba_abbrev": "NYK", "full_name": "New York Knicks", "is_nba": True},
            {"season": 2025, "team_id": "3", "nba_abbrev": "OKC", "full_name": "Oklahoma City Thunder", "is_nba": True},
            {"season": 2025, "team_id": "4", "nba_abbrev": "MIL", "full_name": "Milwaukee Bucks", "is_nba": True},
        ]
        events = [
            {"event_id": "pair", "slug": "nba-nyk-bos-2024-12-17", "title": "Knicks vs. Celtics", "is_game": True, "game_start_time_utc": tip, "game_start_time": "tip", "season": "2024-25"},
            {"event_id": "cup", "slug": "nba-cup-final-2024", "title": "NBA Cup Final: Thunder vs. Bucks", "is_game": False, "game_start_time_utc": tip, "game_start_time": "tip", "season": "2024-25"},
        ]
        rows, _summary = build_crosswalk(schedule, teams, events, [])
        self.assertFalse(any(row["match_status"] == "high_confidence" for row in rows if row["polymarket_event_id"] == "pair"))
        cup = next(row for row in rows if row["match_method"] == "cup_final_manual")
        self.assertEqual(cup["match_status"], "candidate_unresolved")
        self.assertEqual(cup["nba_game_id"], "0062400001")

    def test_license_approval_does_not_imply_research_or_pregame(self) -> None:
        sql = MIGRATION.read_text(encoding="utf-8")
        self.assertNotIn("WHEN d.license_classification = 'approved' THEN 'approved'", sql)
        self.assertNotIn("WHEN d.license_status = 'approved' THEN 'approved'", sql)
        self.assertIn("latest.decision = 'approved'", sql)
        self.assertIn("latest.overall_result = 'pass'", sql)
        self.assertIn("data_quality_status", sql)
        self.assertIn("temporal_eligibility", sql)
        self.assertNotIn("CREATE TABLE raw.polymarket_nba_prices", sql)
        self.assertNotIn("CREATE TABLE raw.polymarket_nba_trades", sql)
        self.assertEqual(LICENSE_STATUS, "approved")
        from ingestion.nba.spec import by_source_dataset

        injury = by_source_dataset()["injury_report"]
        events = by_source_dataset()["game_events"]
        lines = by_source_dataset()["betting_lines"]
        self.assertEqual(injury["license_status"], "approved")
        self.assertEqual(injury["research_approval"], "blocked")
        self.assertTrue(injury["uses"]["pregame_prediction"]["allowed"])
        self.assertFalse(injury["uses"]["live_prediction"]["allowed"])
        self.assertFalse(events["uses"]["live_prediction"]["allowed"])
        self.assertFalse(events["uses"]["pregame_prediction"]["allowed"])
        self.assertFalse(lines["uses"]["pregame_prediction"]["allowed"])
        self.assertTrue(lines["uses"]["sportsbook_comparison"]["allowed"])
        self.assertIn("retrospective", lines["uses"]["sportsbook_comparison"]["lag_rule"].lower())

    def test_reconcile_does_not_collapse_equal_counts(self) -> None:
        tip = datetime(2024, 1, 1, tzinfo=timezone.utc)
        rows = [
            {"polymarket_event_id": "in", "nba_game_id": "0022300001", "match_method": "slug_date", "match_status": "high_confidence", "nba_game_date": datetime(2024, 1, 1).date(), "polymarket_game_start_time_utc": tip, "nba_scheduled_start_utc": tip},
            {"polymarket_event_id": "out", "nba_game_id": "0022600001", "match_method": "slug_date", "match_status": "candidate_unresolved", "nba_game_date": datetime(2026, 11, 1).date(), "polymarket_game_start_time_utc": tip, "nba_scheduled_start_utc": tip},
        ]
        summary = reconcile(rows)
        self.assertEqual(summary["set_a_in_window_pair_slug"], 1)
        self.assertEqual(summary["set_b_exact_scheduled_start"], 2)
        self.assertEqual(summary["only_a"], 0)
        self.assertEqual(summary["only_b"], 1)
        self.assertNotEqual(summary["set_a_in_window_pair_slug"], summary["set_b_exact_scheduled_start"])

    def test_gate_14_passes_the_reconciled_2727_cohort(self) -> None:
        summary = dict(CROSSWALK_RECONCILIATION)
        self.assertTrue(crosswalk_is_reconciled(summary))
        check = _crosswalk(summary, "players")
        self.assertEqual(check["result"], "pass")
        self.assertIn("not the crosswalk", check["observed"]["participation"])
        self.assertNotEqual(summary["set_a_in_window_pair_slug"], summary["intersection"])
        self.assertEqual(summary["only_a"], 29)
        self.assertEqual(summary["only_b"], 29)

    def test_gate_14_rejects_raising_verified_count_to_2733(self) -> None:
        forced = dict(CROSSWALK_RECONCILIATION)
        forced["high_confidence"] = 2733
        forced["high_confidence_events"] = 2733
        forced["high_confidence_games"] = 2733
        forced["rejected_ambiguous"] = 0
        self.assertFalse(crosswalk_is_reconciled(forced))
        self.assertEqual(_crosswalk(forced, "games")["result"], "fail")

    def test_injury_report_game_id_references_schedule_not_games(self) -> None:
        import duckdb
        import pyarrow.parquet as pq

        tip = datetime(2026, 12, 12, 22, 0, tzinfo=timezone.utc)
        report = datetime(2026, 12, 12, 21, 45, tzinfo=timezone.utc)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            schedule = root / "schedule.parquet"
            games = root / "games.parquet"
            injury = root / "injury.parquet"
            logs = root / "logs.parquet"
            pq.write_table(pa.table({
                "season": pa.array([2027], type=pa.int32()),
                "game_id": ["0022600341"],
                "game_date": pa.array([datetime(2026, 12, 12).date()]),
                "start_time": pa.array([tip]),
                "home_team_id": ["1610612763"],
                "away_team_id": ["1610612749"],
            }), schedule)
            pq.write_table(pa.table({
                "season": pa.array([2027], type=pa.int32()),
                "game_id": ["0022600001"],
                "game_date": pa.array([datetime(2026, 12, 1).date()]),
            }), games)
            pq.write_table(pa.table({
                "season": pa.array([2027], type=pa.int32()),
                "game_id": ["0022600341"],
                "game_date": pa.array([datetime(2026, 12, 12).date()]),
                "team_id": ["1610612749"],
                "player_id": ["2544"],
                "report_time": pa.array([report]),
            }), injury)
            pq.write_table(pa.table({
                "season": pa.array([2027], type=pa.int32()),
                "game_id": ["0022600341"],
                "team_id": ["1610612749"],
            }), logs)
            reference = {"games": [str(games)], "schedule": [str(schedule)]}
            connection = duckdb.connect()
            connection.execute("SET TimeZone = 'UTC'")
            injury_check = _referential(
                connection, "injury_report", f"read_parquet('{injury}')", reference,
            )
            log_check = _referential(
                connection, "team_game_logs", f"read_parquet('{logs}')", reference,
            )
            self.assertEqual(injury_check["result"], "pass")
            self.assertEqual(injury_check["observed"]["foreign_key"], "schedule.game_id")
            self.assertEqual(injury_check["observed"]["missing_from_schedule_count"], 0)
            self.assertEqual(injury_check["observed"]["rows_at_or_after_scheduled_tip"], 0)
            self.assertGreater(injury_check["observed"]["distinct_game_ids_absent_from_games"], 0)
            self.assertEqual(log_check["result"], "fail")
            self.assertIn("0022600341", log_check["observed"]["orphan_game_ids"])
            orphan = root / "orphan_injury.parquet"
            pq.write_table(pa.table({
                "season": pa.array([2027], type=pa.int32()),
                "game_id": ["0099999999"],
                "game_date": pa.array([datetime(2026, 12, 12).date()]),
                "team_id": ["1610612749"],
                "player_id": ["2544"],
                "report_time": pa.array([report]),
            }), orphan)
            orphan_check = _referential(
                connection, "injury_report", f"read_parquet('{orphan}')", reference,
            )
            self.assertEqual(orphan_check["result"], "fail")
            self.assertEqual(orphan_check["observed"]["missing_from_schedule"], ["0099999999"])
            connection.close()


if __name__ == "__main__":
    unittest.main()
