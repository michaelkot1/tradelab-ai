"""Research catalog, temporal rules, and read-only SQL guard.

PostgreSQL is the catalog these tests read. GCS is not required here.
"""

from __future__ import annotations

import sys
import threading
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import duckdb

from query import catalog
from query.examples import EXAMPLES
from query.research import (
    ResearchCatalog,
    ResearchModeError,
    ResearchQueryError,
    _execute,
    _readonly_postgres,
    attach_logical_views,
)
from query.sql_guard import check_sql
from query.temporal import parse_prediction_time

REQUIRED_FIELDS = (
    "name",
    "description",
    "provider",
    "category",
    "grain",
    "source_revision",
    "validation_status",
    "storage_location",
    "kind",
)


class SqlGuardTests(unittest.TestCase):
    def test_analytical_select_and_cte_are_allowed(self) -> None:
        select = check_sql(
            "SELECT game_id, avg(pts) OVER (PARTITION BY team_id ORDER BY game_date "
            "ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS prior_pts "
            "FROM nba.team_game_logs WHERE season = 2025"
        )
        cte = check_sql(
            "WITH recent AS (SELECT pts FROM nba.team_game_logs WHERE season = 2025 LIMIT 5) "
            "SELECT avg(pts) FROM recent"
        )
        self.assertTrue(select.allowed)
        self.assertTrue(cte.allowed)
        self.assertIn(("", "nba", "team_game_logs"), select.relations)

    def test_writes_and_admin_statements_are_rejected(self) -> None:
        statements = [
            "INSERT INTO nba.team_game_logs VALUES (1)",
            "UPDATE nba.team_game_logs SET pts = 0",
            "DELETE FROM nba.team_game_logs",
            "DROP VIEW prices",
            "CREATE TABLE extra (id integer)",
            "ALTER TABLE prices ADD COLUMN extra integer",
            "COPY (SELECT 1) TO '/tmp/out.parquet'",
            "ATTACH 'host=localhost' AS other (TYPE postgres)",
            "DETACH pg",
            "INSTALL httpfs",
            "SELECT 1; DROP VIEW prices",
        ]
        for sql in statements:
            decision = check_sql(sql)
            self.assertFalse(decision.allowed, sql)

    def test_paths_secrets_and_scans_are_rejected(self) -> None:
        statements = [
            "SELECT * FROM read_parquet('gs://tradelab-data-lake/raw/nba/x.parquet')",
            "SELECT * FROM read_csv('/tmp/secrets.csv')",
            "SELECT * FROM duckdb_secrets()",
            "SELECT getenv('POSTGRES_PASSWORD')",
            "SELECT * FROM 'gs://tradelab-data-lake/raw/nba/x.parquet'",
            "SELECT * FROM '/tmp/lake.parquet'",
            "WITH stolen AS (SELECT * FROM read_text('gs://tradelab-data-lake/EXPORT_COMPLETE.json')) SELECT * FROM stolen",
        ]
        for sql in statements:
            decision = check_sql(sql)
            self.assertFalse(decision.allowed, sql)

    def test_examples_pass_the_guard(self) -> None:
        for example in EXAMPLES:
            decision = check_sql(example["sql"])
            self.assertTrue(decision.allowed, example["id"] + " " + decision.reason)


class CatalogTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.research = ResearchCatalog()
        cls.datasets = cls.research.list_datasets()

    def test_thirty_two_physical_nba_datasets_are_discoverable(self) -> None:
        physical = [row for row in self.datasets if row.kind == "physical" and row.name.startswith("nba.")]
        self.assertEqual(len(physical), 32)
        self.assertTrue(all(row.validated for row in physical))
        self.assertTrue(all(row.historically_research_approved for row in physical))
        self.assertTrue(all(row.available for row in physical))
        self.assertFalse(any(row.pregame_research_approved for row in physical))
        self.assertFalse(any(row.live_research_approved for row in physical))
        names = {row.name for row in physical}
        self.assertIn("nba.team_game_logs", names)
        self.assertIn("nba.injury_report", names)
        self.assertIn("nba.players", names)
        self.assertNotIn("nba.player_season_stats_per_game", names)

    def test_polymarket_datasets_and_crosswalk_are_discoverable(self) -> None:
        names = {row.name: row for row in self.datasets}
        for name in ("polymarket.prices", "polymarket.trades", "polymarket.events", "polymarket.markets", "crosswalk.game_mappings"):
            self.assertIn(name, names)
            self.assertTrue(names[name].available)
        self.assertEqual(names["polymarket.prices"].kind, "physical")
        self.assertEqual(names["polymarket.events"].kind, "relational")
        self.assertEqual(names["crosswalk.game_mappings"].kind, "relational")
        self.assertGreater(names["polymarket.prices"].row_count or 0, 0)
        self.assertGreater(names["polymarket.trades"].row_count or 0, 0)

    def test_derived_views_are_not_physical_datasets(self) -> None:
        derived = [row for row in self.datasets if row.kind == "derived_view"]
        self.assertEqual(
            {row.name for row in derived},
            {
                "nba.player_season_stats_per_game",
                "nba.player_season_stats_per_36",
                "nba.player_season_stats_per_100",
            },
        )
        self.assertTrue(all(not row.validated for row in derived))
        self.assertTrue(all(not row.historically_research_approved for row in derived))
        self.assertTrue(all(row.row_count is None for row in derived))
        aliases = self.research.list_datasets(include_aliases=True)
        raw_aliases = [row for row in aliases if row.kind == "alias"]
        self.assertEqual(len(raw_aliases), 32)
        self.assertTrue(all(row.physical_dataset and row.physical_dataset != row.name for row in raw_aliases))

    def test_every_dataset_has_required_metadata(self) -> None:
        for row in self.datasets:
            for field_name in REQUIRED_FIELDS:
                value = getattr(row, field_name)
                self.assertTrue(value, f"{row.name} missing {field_name}")
            self.assertIs(row.pregame_research_approved, False)
            self.assertIs(row.live_research_approved, False)
            self.assertIn(row.kind, {"physical", "derived_view", "relational"})

    def test_filters(self) -> None:
        nba = self.research.list_datasets(provider="llimllib")
        self.assertTrue(all("llimllib" in row.provider for row in nba))
        injury = self.research.list_datasets(category="injury")
        self.assertIn("nba.injury_report", {row.name for row in injury})
        season = self.research.list_datasets(season="2024-25", kind="physical")
        self.assertTrue(any(row.name == "nba.team_game_logs" for row in season))
        passed = self.research.list_datasets(validation_status="pass", kind="physical")
        self.assertTrue(all(row.validation_status == "pass" for row in passed if row.name.startswith("nba.")))

    def test_schema_types_and_timestamp_roles(self) -> None:
        logs = self.research.describe_dataset("nba_team_game_logs")
        game_id = next(column for column in logs.columns if column["column_name"] == "game_id")
        self.assertIn("string", game_id["sql_type"].lower())
        self.assertIn("text", game_id["definition"].lower())
        pts = next(column for column in logs.columns if column["column_name"] == "pts")
        self.assertEqual(pts["unit"], "points")

        events = self.research.describe_dataset("nba.game_events")
        clock = next(column for column in events.columns if column["column_name"] == "time")
        self.assertEqual(clock["temporal_class"], "game_clock_elapsed")
        self.assertEqual(clock["timestamp_role"], "game_clock_seconds")
        self.assertIn("not UTC", events.timestamp_inventory["game_clock_seconds"])
        self.assertIn("not manufactured", events.timestamp_inventory["actual_start_time_utc"])
        self.assertTrue(any(column["column_name"] == "game_clock_elapsed_seconds" for column in events.columns))

        injury = self.research.describe_dataset("nba.injury_report")
        published = next(column for column in injury.columns if column["column_name"] == "report_time")
        self.assertEqual(published["temporal_class"], "publication_time")
        self.assertEqual(published["timestamp_role"], "report_published_at_utc")
        self.assertTrue(any("not" in item["description"].lower() and "healthy" in item["description"].lower() for item in injury.known_missing))
        mappings = {(item["source_column"], item["canonical_column"]) for item in injury.column_mappings}
        self.assertIn(("report_time", "published_at_utc"), mappings)

        schedule = self.research.describe_dataset("nba.schedule")
        start = next(column for column in schedule.columns if column["column_name"] == "start_time")
        self.assertEqual(start["temporal_class"], "scheduled_time")
        self.assertIn("not actual", start["definition"].lower())

        lines = self.research.describe_dataset("nba.betting_lines")
        self.assertTrue(lines.summary.retrospective_only)
        self.assertIn("not present", lines.timestamp_inventory["actual_start_time_utc"])
        close = next(column for column in lines.columns if column["column_name"] == "close_spread")
        self.assertIn("No observation timestamp", close["definition"])

        status = self.research.describe_dataset("nba.player_game_status")
        label = next(column for column in status.columns if column["column_name"] == "status")
        self.assertIn("Retrospective", label["definition"])

    def test_column_search_uses_meanings(self) -> None:
        clock = self.research.search_columns("game clock")
        clock_names = {(item.dataset, item.column_name) for item in clock}
        self.assertIn(("nba.game_events", "time"), clock_names)
        self.assertIn(("nba.game_rotations", "in_time"), clock_names)
        self.assertIn("not UTC", clock[0].explanation)

        injuries = self.research.search_columns("player injuries")
        injury_columns = {item.column_name for item in injuries if item.dataset == "nba.injury_report"}
        self.assertIn("report_time", injury_columns)
        self.assertIn("status", injury_columns)
        self.assertTrue(any("not" in item.explanation.lower() and "healthy" in item.explanation.lower() for item in injuries))

        lines = self.research.search_columns("betting lines")
        self.assertTrue(any(item.dataset == "nba.betting_lines" and item.column_name == "close_spread" for item in lines))
        self.assertTrue(any("retrospective" in item.explanation.lower() or "timestamp" in item.explanation.lower() for item in lines))

        prices = self.research.search_columns("market probability")
        self.assertTrue(any(item.dataset == "polymarket.prices" and item.column_name == "price" for item in prices))
        turnovers = self.research.search_columns("turnovers")
        self.assertTrue(any(item.column_name == "tov" for item in turnovers))
        possessions = self.research.search_columns("possessions")
        self.assertTrue(any(item.column_name == "poss" for item in possessions))

    def test_temporal_eligibility_blocks_pregame_and_live(self) -> None:
        historical = self.research.validate_temporal_eligibility(
            ["nba.injury_report", "nba.team_game_logs"],
            "2026-10-20T02:30:00Z",
            "historical",
        )
        self.assertTrue(historical["mode_approved"])
        self.assertTrue(historical["eligible"])
        self.assertTrue(historical["conditional"])
        self.assertEqual(historical["rows_removed"], 0)
        self.assertTrue(any("report_time" in warning or "publication" in warning.lower() for warning in historical["warnings"]))

        pregame = self.research.validate_temporal_eligibility(
            ["nba.injury_report"],
            "2026-10-20T02:30:00Z",
            "pregame",
        )
        self.assertFalse(pregame["mode_approved"])
        self.assertFalse(pregame["eligible"])
        self.assertTrue(pregame["errors"])

        live = self.research.validate_temporal_eligibility(
            ["nba.game_events"],
            "2026-10-20T02:30:00Z",
            "live",
        )
        self.assertFalse(live["eligible"])
        self.assertTrue(any("game-clock" in warning or "not UTC" in warning for warning in live["warnings"]))

        lines = self.research.validate_temporal_eligibility(
            ["nba.betting_lines"],
            prediction_time="2026-10-20T02:30:00Z",
            research_mode="historical",
        )
        self.assertFalse(lines["eligible"])
        self.assertTrue(any("timestamp" in error.lower() for error in lines["errors"]))

        status = self.research.validate_temporal_eligibility(
            ["nba.player_game_status"],
            "2026-10-20T02:30:00Z",
            "historical",
        )
        self.assertFalse(status["eligible"])
        self.assertTrue(status["datasets"][0]["retrospective"])

    def test_prediction_time_requires_a_zone(self) -> None:
        with self.assertRaises(ValueError):
            parse_prediction_time("2026-10-20T02:30:00")

    def test_verified_crosswalk_counts_and_exclusion(self) -> None:
        verified = self.research.get_game_mappings()
        self.assertEqual(verified.status, "verified")
        self.assertEqual(verified.row_count, 2727)
        self.assertEqual(verified.cohort_counts["high_confidence"]["events"], 2727)
        self.assertEqual(verified.cohort_counts["high_confidence"]["games"], 2727)
        self.assertTrue(verified.one_to_one)
        self.assertTrue(verified.ambiguous_excluded)
        self.assertFalse(verified.scheduled_start_is_actual_tipoff)
        self.assertTrue(all(row["match_status"] == "high_confidence" for row in verified.rows))
        self.assertTrue(all(isinstance(row["nba_game_id"], str) for row in verified.rows))
        ambiguous = self.research.get_game_mappings("ambiguous")
        self.assertEqual(ambiguous.row_count, 6)
        self.assertEqual(ambiguous.cohort_counts["rejected_ambiguous"]["events"], 6)
        self.assertEqual(ambiguous.cohort_counts["rejected_ambiguous"]["games"], 3)
        self.assertTrue(all(row["match_status"] == "rejected_ambiguous" for row in ambiguous.rows))
        verified_events = {row["polymarket_event_id"] for row in verified.rows}
        ambiguous_events = {row["polymarket_event_id"] for row in ambiguous.rows}
        self.assertTrue(verified_events.isdisjoint(ambiguous_events))
        unmatched = self.research.get_game_mappings("unmatched_nba", limit=10)
        self.assertEqual(unmatched.row_count, 940)
        self.assertEqual(unmatched.returned_rows, 10)
        self.assertTrue(unmatched.truncated)
        sample = self.research.get_game_mappings(nba_game_id="0022400061")
        self.assertEqual(sample.row_count, 1)
        self.assertEqual(sample.rows[0]["polymarket_slug"], "nba-nyk-bos-2024-10-22")
        self.assertTrue(sample.rows[0]["start_time_equal"])

    def test_postgres_metadata_connection_is_read_only(self) -> None:
        connection = _readonly_postgres()
        try:
            with self.assertRaises(Exception):
                with connection.cursor() as cursor:
                    cursor.execute(
                        "INSERT INTO raw.validation_check_definitions (check_name, required, description) "
                        "VALUES ('research_access_should_fail', false, 'must not persist')"
                    )
        finally:
            connection.close()

    def test_query_rejects_writes_without_opening_the_lake(self) -> None:
        research = ResearchCatalog()

        def fail_open() -> duckdb.DuckDBPyConnection:
            raise AssertionError("The lake connection should not open for a rejected statement.")

        research._open = fail_open  # type: ignore[method-assign]
        with self.assertRaises(ResearchQueryError):
            research.query("DROP VIEW prices")
        with self.assertRaises(ResearchModeError):
            research.query("SELECT 1", research_mode="pregame")
        with self.assertRaises(ResearchModeError):
            research.query("SELECT 1", research_mode="live")

    def test_result_limit_provenance_and_parameters(self) -> None:
        research = ResearchCatalog(max_rows=2)
        connection = duckdb.connect(database=":memory:")
        connection.execute(
            """
            CREATE VIEW nba_team_game_logs AS
            SELECT '0022400061' AS game_id,
                   CAST(range AS INTEGER) AS pts,
                   2025 AS season,
                   DATE '2024-10-22' AS game_date,
                   '1610612738' AS team_id
            FROM range(5)
            """
        )
        connection.execute(
            """
            CREATE VIEW catalog_storage AS
            SELECT 'gcs' AS backend, 'unit-revision' AS revision, false AS fallback
            """
        )
        attach_logical_views(connection)
        session = research.session()
        session._connection = connection
        session._postgres_attached = True
        session._polymarket_ready = True
        session._nba_ready = True
        result = session.query(
            "SELECT game_id, pts FROM nba.team_game_logs WHERE pts > ? ORDER BY pts",
            [0],
            research_mode="historical",
            prediction_time="2026-10-20T02:30:00Z",
        )
        session.close()

        self.assertEqual(result.row_count, 2)
        self.assertTrue(result.truncated)
        self.assertEqual(result.rows[0]["game_id"], "0022400061")
        self.assertIsInstance(result.rows[0]["game_id"], str)
        self.assertEqual(result.provenance.parameter_count, 1)
        self.assertNotIn("parameters", result.provenance.to_dict())
        self.assertTrue(result.provenance.query_hash)
        self.assertIn("nba.team_game_logs", result.provenance.dataset_names)
        self.assertTrue(result.provenance.source_revisions["nba.team_game_logs"])
        self.assertTrue(any("prediction_time" in warning for warning in result.temporal_warnings))
        self.assertFalse(result.revisions["polymarket_fallback"])
        saved = result.save_provenance(Path("/tmp/tradelab-research-provenance.json"))
        self.assertTrue(saved.is_file())
        text = saved.read_text(encoding="utf-8")
        self.assertNotIn("0022400061", text)
        self.assertIn(result.provenance.query_hash, text)

    def test_gcs_storage_is_explicit_and_does_not_fall_back_here(self) -> None:
        research = ResearchCatalog(storage="gcs")
        seen: list[str] = []

        def fail_open_parquet(con, revision, storage, require_complete):
            seen.append(storage)
            raise RuntimeError(
                "Could not open gs://tradelab-data-lake. GCS mode does not fall back to local Parquet files. "
                "password=should-not-leak"
            )

        original = catalog._open_parquet
        catalog._open_parquet = fail_open_parquet  # type: ignore[method-assign]
        try:
            with self.assertRaises(ResearchQueryError) as caught:
                # Lake relation forces GCS init. Postgres-only SELECT 1 no longer opens GCS.
                research.query("SELECT 1 FROM polymarket.prices LIMIT 1")
        finally:
            catalog._open_parquet = original  # type: ignore[method-assign]
        self.assertEqual(seen, ["gcs"])
        self.assertNotIn("should-not-leak", str(caught.exception))
        self.assertNotIn("password=", str(caught.exception).lower())

    def test_timeout_rejects_a_runaway_statement(self) -> None:
        connection = duckdb.connect(database=":memory:")
        try:
            with self.assertRaises(ResearchQueryError):
                _execute(connection, "SELECT sum(range) FROM range(1000000000000)", [], 0.05)
        finally:
            connection.close()

    def test_guard_calls_are_independent(self) -> None:
        errors: list[BaseException] = []

        def check() -> None:
            try:
                decision = check_sql("SELECT * FROM polymarket.prices WHERE source_season = '2024-25' LIMIT 1")
                if not decision.allowed:
                    raise AssertionError(decision.reason)
            except BaseException as exc:  # noqa: BLE001 - collected across threads
                errors.append(exc)

        threads = [threading.Thread(target=check) for _ in range(4)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(errors, [])


if __name__ == "__main__":
    unittest.main()
