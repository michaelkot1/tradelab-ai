"""Unit tests for ResearchSession (fixtures; no GCS required)."""

from __future__ import annotations

import threading
import unittest
from unittest import mock

import duckdb

from query.research import ResearchCatalog, ResearchModeError, ResearchQueryError, attach_logical_views
from query.session import ResearchSession, statement_needs_lake


class ResearchSessionTests(unittest.TestCase):
    def test_statement_needs_lake_classification(self) -> None:
        self.assertFalse(statement_needs_lake([("pg", "raw", "dataset_definitions")]))
        self.assertFalse(statement_needs_lake([("", "crosswalk", "verified_games")]))
        self.assertFalse(statement_needs_lake([("", "polymarket", "events")]))
        self.assertTrue(statement_needs_lake([("", "polymarket", "prices")]))
        self.assertTrue(statement_needs_lake([("", "nba", "schedule")]))
        self.assertTrue(statement_needs_lake([("", "main", "nba_team_game_logs")]))

    def test_postgres_only_skips_lake_setup(self) -> None:
        session = ResearchSession(storage="gcs")
        connection = duckdb.connect(database=":memory:")
        connection.execute("CREATE SCHEMA IF NOT EXISTS pg; CREATE SCHEMA IF NOT EXISTS raw;")
        # Minimal stand-in so attach_logical_views can create crosswalk views after a fake attach.
        session._connection = connection
        session._postgres_attached = True
        session._polymarket_ready = False
        session._nba_ready = False
        connection.execute(
            """
            CREATE VIEW crosswalk_verified AS
            SELECT '0022400061' AS nba_game_id
            """
        )
        # Bypass real postgres attach; inject crosswalk view the way attach_logical_views would.
        connection.execute("CREATE SCHEMA IF NOT EXISTS crosswalk")
        connection.execute(
            "CREATE OR REPLACE VIEW crosswalk.verified_games AS SELECT '0022400061' AS nba_game_id"
        )
        connection.execute(
            "CREATE VIEW catalog_storage AS SELECT 'gcs' AS backend, 'unit' AS revision, false AS fallback"
        )

        def boom(*args, **kwargs):
            raise AssertionError("Lake setup must not run for a crosswalk-only query.")

        with mock.patch.object(session, "_ensure_lake", side_effect=boom):
            # snapshot is required; feed a tiny one
            from query.research import DatasetSummary

            summary = DatasetSummary(
                name="crosswalk.game_mappings",
                registry_name="nba_game_crosswalk",
                description="x",
                provider="t",
                category="c",
                grain="g",
                kind="relational",
                source_revision="a",
                curated_revision=None,
                seasons=[],
                season_end_years=[],
                date_coverage={},
                row_count=1,
                storage_location="pg",
                validation_status="pass",
                data_quality_status="not_nba_gate",
                available=True,
                validated=True,
                historically_research_approved=True,
                pregame_research_approved=False,
                live_research_approved=False,
                retrospective_only=False,
                additional_temporal_restrictions=[],
                temporal_eligibility="scheduled_tip_not_actual",
                query_view="crosswalk.game_mappings",
                approval_scope="verified_high_confidence_only",
            )
            session._snapshot = {
                "datasets": [summary],
                "datasets_by_name": {"crosswalk.game_mappings": summary},
                "columns": {},
                "rules": {},
                "mappings": {},
                "exceptions": {},
                "notes": {},
                "primary_keys": {},
            }
            result = session.query(
                "SELECT nba_game_id FROM crosswalk.verified_games LIMIT 1",
                research_mode="historical",
            )
        self.assertEqual(result.row_count, 1)
        self.assertFalse(session.lake_ready)
        session.close()

    def test_pregame_and_live_refused_without_lake(self) -> None:
        session = ResearchSession(storage="gcs")

        def boom(*args, **kwargs):
            raise AssertionError("Must not open a connection for a refused mode.")

        session._ensure_open = boom  # type: ignore[method-assign]
        for mode in ("pregame", "live"):
            with self.assertRaises(ResearchModeError):
                session.query("SELECT 1", research_mode=mode)
        session.close()

    def test_context_manager_closes(self) -> None:
        with ResearchSession(storage="local") as session:
            session._ensure_open()
            self.assertIsNotNone(session._connection)
        self.assertTrue(session.closed)

    def test_catalog_query_delegates_to_session(self) -> None:
        research = ResearchCatalog(max_rows=2)
        connection = duckdb.connect(database=":memory:")
        connection.execute(
            """
            CREATE VIEW nba_team_game_logs AS
            SELECT '0022400061' AS game_id, CAST(range AS INTEGER) AS pts
            FROM range(5)
            """
        )
        connection.execute(
            "CREATE VIEW catalog_storage AS SELECT 'gcs' AS backend, 'unit' AS revision, false AS fallback"
        )
        attach_logical_views(connection)
        session = research.session()
        session._connection = connection
        session._postgres_attached = True
        session._polymarket_ready = True
        session._nba_ready = True
        from query.research import DatasetSummary

        summary = DatasetSummary(
            name="nba.team_game_logs",
            registry_name="nba_team_game_logs",
            description="x",
            provider="t",
            category="c",
            grain="g",
            kind="physical",
            source_revision="src",
            curated_revision="cur",
            seasons=["2024-25"],
            season_end_years=[2025],
            date_coverage={},
            row_count=5,
            storage_location="gcs",
            validation_status="pass",
            data_quality_status="pass",
            available=True,
            validated=True,
            historically_research_approved=True,
            pregame_research_approved=False,
            live_research_approved=False,
            retrospective_only=True,
            additional_temporal_restrictions=["postgame_results_prior_game_lag_only"],
            temporal_eligibility="postgame_results_prior_game_lag_only",
            query_view="nba.team_game_logs",
            approval_scope="nba_historical_validation",
            physical_dataset="nba.team_game_logs",
        )
        session._snapshot = {
            "datasets": [summary],
            "datasets_by_name": {"nba.team_game_logs": summary},
            "columns": {},
            "rules": {},
            "mappings": {},
            "exceptions": {},
            "notes": {},
            "primary_keys": {},
        }
        result = session.query("SELECT game_id, pts FROM nba.team_game_logs ORDER BY pts", research_mode="historical")
        self.assertEqual(result.row_count, 2)
        self.assertTrue(result.truncated)
        session.close()

    def test_session_lock_serializes_threads(self) -> None:
        session = ResearchSession()
        session._ensure_open()
        order: list[int] = []

        def work(n: int) -> None:
            with session._lock:
                order.append(n)

        threads = [threading.Thread(target=work, args=(i,)) for i in range(4)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(sorted(order), [0, 1, 2, 3])
        session.close()


if __name__ == "__main__":
    unittest.main()
