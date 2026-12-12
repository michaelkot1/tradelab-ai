"""Regression checks for the Polymarket NBA DuckDB catalog.

Credential-free tests cover the example SQL, GCS manifest gate, and token refresh.
test_polymarket_catalog_live.py hits GCS and skips when gcloud cannot mint a token.
"""

from __future__ import annotations

import contextlib
import hashlib
import io
import json
import logging
import os
import re
import sys
import tempfile
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import duckdb

from ingestion.huggingface_polymarket_nba import REVISION
from query import catalog

DROPPED_PRICE_TABLE = "raw.polymarket_nba_prices"
DROPPED_TRADE_TABLE = "raw.polymarket_nba_trades"


def sql_without_line_comments(text: str) -> str:
    kept: list[str] = []
    for line in text.splitlines():
        if "--" in line:
            line = line[: line.index("--")]
        if line.strip():
            kept.append(line)
    return "\n".join(kept)


class ExampleQueryTests(unittest.TestCase):
    def test_example_sql_uses_catalog_views_not_dropped_tables(self) -> None:
        path = ROOT / "docs" / "polymarket_nba_example_queries.sql"
        raw = path.read_text(encoding="utf-8")
        executable = sql_without_line_comments(raw)

        self.assertNotIn(DROPPED_PRICE_TABLE, executable)
        self.assertNotIn(DROPPED_TRADE_TABLE, executable)
        self.assertIn("FROM prices", executable)
        self.assertIn("FROM trades", executable)
        self.assertIn("JOIN prices", executable)
        self.assertIn("JOIN markets", executable)
        self.assertIn("raw.polymarket_nba_events", executable)
        self.assertIn("raw.polymarket_nba_markets", executable)
        self.assertIn("raw.lake_datasets", executable)
        self.assertIn("raw.lake_files", executable)

        self.assertIn("gs://tradelab-data-lake/", raw)
        self.assertIn("query.catalog", raw)
        self.assertIn("storage=\"local\"", raw)
        self.assertIn("first outcome token", raw)
        self.assertIn("transaction_hash is not unique", raw)
        self.assertIn("epinnock/polymarket-nba", raw)

    def test_catalog_module_does_not_read_dropped_tables(self) -> None:
        source = (ROOT / "query" / "catalog.py").read_text(encoding="utf-8")
        self.assertNotIn(DROPPED_PRICE_TABLE, source)
        self.assertNotIn(DROPPED_TRADE_TABLE, source)
        self.assertIn("pg.raw.polymarket_nba_events", source)
        self.assertIn("pg.raw.polymarket_nba_markets", source)


class CatalogPathTests(unittest.TestCase):
    def test_gcs_globs_match_the_pinned_revision(self) -> None:
        prefix = (
            "gs://tradelab-data-lake/raw/polymarket/nba/"
            f"revision={REVISION}"
        )
        self.assertEqual(catalog.gcs_revision_uri(REVISION), prefix)
        self.assertEqual(catalog.gcs_parquet_glob(REVISION, "prices"), f"{prefix}/prices/**/*.parquet")
        self.assertEqual(catalog.gcs_parquet_glob(REVISION, "trades"), f"{prefix}/trades/**/*.parquet")

    def test_view_sql_points_at_gcs_parquet(self) -> None:
        prices_sql = catalog._prices_select(catalog.gcs_parquet_glob(REVISION, "prices"), REVISION)
        trades_sql = catalog._trades_select(catalog.gcs_parquet_glob(REVISION, "trades"), REVISION)
        self.assertIn("read_parquet(", prices_sql)
        self.assertIn("hive_partitioning = true", prices_sql)
        self.assertIn("/prices/**/*.parquet", prices_sql)
        self.assertIn(REVISION, prices_sql)
        self.assertIn("read_parquet(", trades_sql)
        self.assertIn("/trades/**/*.parquet", trades_sql)
        self.assertNotIn(DROPPED_PRICE_TABLE, prices_sql)
        self.assertNotIn(DROPPED_TRADE_TABLE, trades_sql)

    def test_each_gcs_connection_requests_its_own_token(self) -> None:
        calls: list[str] = []
        created: list[tuple[str, str, str]] = []

        def fake_token() -> str:
            token = f"unit-test-token-{len(calls)}"
            calls.append(token)
            return token

        def fake_views(con: duckdb.DuckDBPyConnection, prices_glob: str, trades_glob: str, revision: str) -> None:
            created.append((prices_glob, trades_glob, revision))
            con.execute("CREATE VIEW prices AS SELECT 'prices' AS dataset")
            con.execute("CREATE VIEW trades AS SELECT 'trades' AS dataset")

        original_token = catalog.gcloud_access_token
        original_views = catalog.create_parquet_views
        catalog.gcloud_access_token = fake_token
        catalog.create_parquet_views = fake_views
        first = None
        second = None
        try:
            first = catalog.connect(attach_postgres=False, require_complete=False, storage="gcs")
            second = catalog.connect(attach_postgres=False, require_complete=False, storage="gcs")
            self.assertEqual(calls, ["unit-test-token-0", "unit-test-token-1"])
            self.assertEqual(len(created), 2)
            prices_glob = catalog.gcs_parquet_glob(REVISION, "prices")
            trades_glob = catalog.gcs_parquet_glob(REVISION, "trades")
            self.assertEqual(created[0], (prices_glob, trades_glob, REVISION))
            self.assertEqual(created[1], (prices_glob, trades_glob, REVISION))
            self.assertIn(first, catalog._gcs_token_issued_at)
            self.assertIn(second, catalog._gcs_token_issued_at)
            self.assertGreaterEqual(
                catalog._gcs_token_issued_at[second],
                catalog._gcs_token_issued_at[first],
            )
            secret_names = {row[0] for row in first.execute("SELECT name FROM duckdb_secrets()").fetchall()}
            self.assertIn("tradelab_gcs", secret_names)
        finally:
            catalog.gcloud_access_token = original_token
            catalog.create_parquet_views = original_views
            if first is not None:
                first.close()
            if second is not None:
                second.close()


class RefreshGcsTests(unittest.TestCase):
    def test_refresh_skips_a_fresh_token_until_forced_or_aged(self) -> None:
        calls: list[str] = []

        def fake_token() -> str:
            token = f"refresh-token-{len(calls)}"
            calls.append(token)
            return token

        original = catalog.gcloud_access_token
        catalog.gcloud_access_token = fake_token
        connection = duckdb.connect(database=":memory:")
        try:
            self.assertTrue(catalog.refresh_gcs(connection))
            self.assertEqual(calls, ["refresh-token-0"])
            self.assertFalse(catalog.refresh_gcs(connection))
            self.assertEqual(len(calls), 1)

            issued = catalog._gcs_token_issued_at[connection]
            self.assertTrue(catalog.refresh_gcs(connection, force=True))
            self.assertEqual(calls, ["refresh-token-0", "refresh-token-1"])
            self.assertGreaterEqual(catalog._gcs_token_issued_at[connection], issued)

            catalog._gcs_token_issued_at[connection] = time.monotonic() - (
                catalog.GCS_TOKEN_REFRESH_AFTER_SECONDS + 1
            )
            self.assertTrue(catalog.refresh_gcs(connection))
            self.assertEqual(calls[-1], "refresh-token-2")
            secret_names = {row[0] for row in connection.execute("SELECT name FROM duckdb_secrets()").fetchall()}
            self.assertIn("tradelab_gcs", secret_names)
        finally:
            catalog.gcloud_access_token = original
            connection.close()


def _valid_manifest(revision: str = REVISION) -> str:
    return json.dumps(
        {
            "revision": revision,
            "validated_at": "2026-12-11T21:18:45.238072Z",
            "price_rows": 82_904_046,
            "trade_rows": 10_052_314,
        }
    )


@contextlib.contextmanager
def _lake_root(path: Path):
    previous = os.environ.get("TRADELAB_LAKE_ROOT")
    os.environ["TRADELAB_LAKE_ROOT"] = str(path)
    try:
        yield
    finally:
        if previous is None:
            os.environ.pop("TRADELAB_LAKE_ROOT", None)
        else:
            os.environ["TRADELAB_LAKE_ROOT"] = previous


def _write_local_revision(root: Path, revision: str) -> None:
    revision_dir = root / "raw" / "polymarket" / "nba" / f"revision={revision}"
    prices = revision_dir / "prices" / "source_season=2023-24" / "month=2023-12"
    trades = revision_dir / "trades" / "source_season=2023-24" / "month=2023-12"
    prices.mkdir(parents=True)
    trades.mkdir(parents=True)
    connection = duckdb.connect()
    try:
        connection.execute(
            f"""
            COPY (
                SELECT
                    1::BIGINT AS source_row_number,
                    'cid' AS condition_id,
                    'tid' AS token_id,
                    'hourly' AS fidelity,
                    TIMESTAMPTZ '2023-12-18 19:00:03+00' AS timestamp_utc,
                    0.37::DOUBLE AS price
            ) TO '{(prices / "part-000.parquet").as_posix()}' (FORMAT PARQUET)
            """
        )
        connection.execute(
            f"""
            COPY (
                SELECT
                    1::BIGINT AS source_row_number,
                    'tx' AS transaction_hash,
                    'cid' AS condition_id,
                    'tid' AS token_id,
                    'Yes' AS outcome,
                    0::BIGINT AS outcome_index,
                    'BUY' AS side,
                    0.5::DOUBLE AS price,
                    1.0::DOUBLE AS size,
                    'wallet' AS wallet,
                    TIMESTAMPTZ '2023-12-18 19:33:59+00' AS timestamp_utc
            ) TO '{(trades / "part-000.parquet").as_posix()}' (FORMAT PARQUET)
            """
        )
    finally:
        connection.close()
    (revision_dir / "EXPORT_COMPLETE.json").write_text("{}\n", encoding="utf-8")


class GcsManifestTests(unittest.TestCase):
    def setUp(self) -> None:
        self._token = catalog.gcloud_access_token
        self._views = catalog.create_parquet_views
        self._text = catalog._gcs_manifest_text
        self._uri = catalog.gcs_manifest_uri
        self.tokens: list[str] = []

        def fake_token() -> str:
            token = f"manifest-token-{len(self.tokens)}"
            self.tokens.append(token)
            return token

        catalog.gcloud_access_token = fake_token

    def tearDown(self) -> None:
        catalog.gcloud_access_token = self._token
        catalog.create_parquet_views = self._views
        catalog._gcs_manifest_text = self._text
        catalog.gcs_manifest_uri = self._uri

    def test_gcs_connects_when_local_lake_is_absent(self) -> None:
        created: list[tuple[str, str, str]] = []

        def fake_text(_con: duckdb.DuckDBPyConnection, revision: str) -> str:
            return _valid_manifest(revision)

        def fake_views(
            con: duckdb.DuckDBPyConnection,
            prices_glob: str,
            trades_glob: str,
            revision: str,
        ) -> None:
            created.append((prices_glob, trades_glob, revision))
            con.execute("CREATE VIEW prices AS SELECT 1 AS n")
            con.execute("CREATE VIEW trades AS SELECT 1 AS n")

        catalog._gcs_manifest_text = fake_text
        catalog.create_parquet_views = fake_views
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            with _lake_root(root):
                connection = catalog.connect(attach_postgres=False, require_complete=True, storage="gcs")
            marker = root / "raw" / "polymarket" / "nba" / f"revision={REVISION}" / "EXPORT_COMPLETE.json"
            self.assertFalse(marker.exists())
        try:
            self.assertEqual(created[0][0], catalog.gcs_parquet_glob(REVISION, "prices"))
            self.assertEqual(created[0][1], catalog.gcs_parquet_glob(REVISION, "trades"))
            self.assertNotIn(str(root), created[0][0])
            self.assertEqual(connection.execute("SELECT n FROM prices").fetchone(), (1,))
        finally:
            connection.close()

    def test_missing_manifest_does_not_fall_back_to_local(self) -> None:
        catalog.gcs_manifest_uri = lambda revision: "/tmp/tradelab-missing-export-complete.json"
        catalog.create_parquet_views = lambda *_args, **_kwargs: (_ for _ in ()).throw(
            AssertionError("parquet views were opened after a missing manifest")
        )
        with tempfile.TemporaryDirectory() as tmp:
            with _lake_root(Path(tmp)):
                with self.assertRaises(catalog.GcsManifestError) as caught:
                    catalog.connect(attach_postgres=False, require_complete=True, storage="gcs")
        message = str(caught.exception)
        self.assertIn("missing", message)
        self.assertNotIn("fall back", message.lower())

    def test_invalid_incomplete_and_mismatched_manifests_fail(self) -> None:
        cases = {
            "not-json": "not valid JSON",
            json.dumps({"revision": REVISION}): "incomplete",
            json.dumps(
                {
                    "revision": "not-the-pinned-revision",
                    "validated_at": "2026-12-11T21:18:45Z",
                    "price_rows": 1,
                    "trade_rows": 1,
                }
            ): "not-the-pinned-revision",
        }
        for payload, expected in cases.items():
            catalog._gcs_manifest_text = lambda _con, _revision, body=payload: body
            catalog.create_parquet_views = lambda *_args, **_kwargs: (_ for _ in ()).throw(
                AssertionError("parquet views were opened after an invalid manifest")
            )
            with self.assertRaises(catalog.GcsManifestError) as caught:
                catalog.connect(attach_postgres=False, require_complete=True, storage="gcs")
            self.assertIn(expected, str(caught.exception))

    def test_local_mode_reads_its_own_marker_and_fails_without_one(self) -> None:
        gcloud_calls: list[str] = []
        catalog.gcloud_access_token = lambda: gcloud_calls.append("called") or "unused"

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "present"
            _write_local_revision(root, REVISION)
            with _lake_root(root):
                connection = catalog.connect(attach_postgres=False, require_complete=True, storage="local")
            try:
                self.assertEqual(connection.execute("SELECT count(*) FROM prices").fetchone(), (1,))
                self.assertEqual(connection.execute("SELECT count(*) FROM trades").fetchone(), (1,))
            finally:
                connection.close()

        with tempfile.TemporaryDirectory() as tmp:
            with _lake_root(Path(tmp)):
                with self.assertRaises(catalog.LocalLakeError) as caught:
                    catalog.connect(attach_postgres=False, require_complete=True, storage="local")
        self.assertIn("does not read GCS", str(caught.exception))
        self.assertIn(REVISION, str(caught.exception))
        self.assertEqual(gcloud_calls, [])


class _RecordingConnection:
    """Forwards DuckDB calls and records bearer-token parameter hashes."""

    def __init__(self, connection: duckdb.DuckDBPyConnection) -> None:
        self._connection = connection
        self.secret_parameter_digests: list[str] = []

    def execute(self, sql: str, params: list[str] | None = None) -> duckdb.DuckDBPyConnection:
        if params and "SECRET" in sql.upper() and "BEARER_TOKEN" in sql.upper():
            self.secret_parameter_digests.append(
                hashlib.sha256(str(params[0]).encode()).hexdigest()[:16]
            )
        if params is None:
            return self._connection.execute(sql)
        return self._connection.execute(sql, params)

    def close(self) -> None:
        self._connection.close()


class TokenRotationTests(unittest.TestCase):
    def test_force_refresh_replaces_secret_without_persisting_the_token(self) -> None:
        tokens = ["bearer-old-token-aaa", "bearer-new-token-bbb"]
        issued = {"index": 0}

        def fake_token() -> str:
            token = tokens[issued["index"]]
            issued["index"] += 1
            return token

        records: list[str] = []

        class Capture(logging.Handler):
            def emit(self, record: logging.LogRecord) -> None:
                records.append(record.getMessage())

        handler = Capture()
        root_logger = logging.getLogger()
        root_logger.addHandler(handler)
        original = catalog.gcloud_access_token
        catalog.gcloud_access_token = fake_token
        raw = duckdb.connect(database=":memory:")
        connection = _RecordingConnection(raw)
        try:
            catalog.configure_gcs(connection)  # type: ignore[arg-type]
            catalog._gcs_token_issued_at[connection] = time.monotonic() - (
                catalog.GCS_TOKEN_REFRESH_AFTER_SECONDS + 5
            )
            self.assertTrue(catalog.refresh_gcs(connection, force=False))  # type: ignore[arg-type]
            self.assertEqual(len(connection.secret_parameter_digests), 2)
            self.assertNotEqual(
                connection.secret_parameter_digests[0],
                connection.secret_parameter_digests[1],
            )
            self.assertEqual(
                connection.secret_parameter_digests[0],
                hashlib.sha256(tokens[0].encode()).hexdigest()[:16],
            )
            self.assertEqual(
                connection.secret_parameter_digests[1],
                hashlib.sha256(tokens[1].encode()).hexdigest()[:16],
            )
            stored = raw.execute(
                """
                SELECT persistent, storage, secret_string
                FROM duckdb_secrets()
                WHERE name = 'tradelab_gcs'
                """
            ).fetchone()
            self.assertIsNotNone(stored)
            self.assertEqual(stored[0], False)
            self.assertEqual(stored[1], "memory")
            visible = "\n".join(records) + "\n" + str(stored[2])
            for token in tokens:
                self.assertNotIn(token, visible)
            self.assertIn("bearer_token=redacted", str(stored[2]))
        finally:
            root_logger.removeHandler(handler)
            catalog.gcloud_access_token = original
            raw.close()


class LegacyEntrypointTests(unittest.TestCase):
    def test_export_and_import_commands_exit_before_querying_postgres(self) -> None:
        from ingestion.huggingface_polymarket_nba import main as import_main
        from ingestion.polymarket_nba_lake import main as export_main

        stderr = io.StringIO()
        with contextlib.redirect_stderr(stderr):
            self.assertEqual(export_main(["export"]), 2)
            self.assertEqual(export_main(["validate"]), 2)
            self.assertEqual(import_main(["import"]), 2)
            self.assertEqual(import_main(["validate"]), 2)
            self.assertEqual(import_main(["resume"]), 2)
            self.assertEqual(import_main(["all"]), 2)
        message = stderr.getvalue()
        self.assertIn("query.catalog.connect()", message)
        self.assertIn("raw.polymarket_nba_prices", message)
        self.assertNotIn("bearer", message.lower())


class _FakeCursor:
    def __init__(self, connection: "_FakeConnection") -> None:
        self._connection = connection
        self._rows: list[tuple[str, str]] = []

    def __enter__(self) -> "_FakeCursor":
        return self

    def __exit__(self, *_args: object) -> bool:
        return False

    def execute(self, sql: str, _params: tuple[object, ...] | None = None) -> None:
        self._connection.statements.append(sql)
        if "SELECT version, checksum" in sql:
            self._rows = list(self._connection.applied)
        else:
            self._rows = []

    def fetchall(self) -> list[tuple[str, str]]:
        return self._rows


class _FakeConnection:
    """In-memory stand-in for a PostgreSQL connection. It never opens a socket."""

    def __init__(self, applied: list[tuple[str, str]] | None = None) -> None:
        self.applied = applied or []
        self.statements: list[str] = []
        self.closed = False

    def cursor(self) -> _FakeCursor:
        return _FakeCursor(self)

    def commit(self) -> None:
        return None

    def rollback(self) -> None:
        return None

    def close(self) -> None:
        self.closed = True


class DroppedTableMigrationTests(unittest.TestCase):
    def test_migration_files_that_create_dropped_tables_are_recognized(self) -> None:
        import db.migrate as migrate

        prices = (ROOT / "db" / "migrations" / "001_raw_polymarket_nba.sql").read_text(encoding="utf-8")
        indexes = (ROOT / "db" / "migrations" / "002_raw_polymarket_nba_indexes.sql").read_text(encoding="utf-8")
        manifests = (ROOT / "db" / "migrations" / "003_lake_manifests.sql").read_text(encoding="utf-8")
        self.assertTrue(migrate.sql_recreates_dropped_price_or_trade_tables(prices))
        self.assertFalse(migrate.sql_recreates_dropped_price_or_trade_tables(indexes))
        self.assertTrue(migrate.sql_indexes_dropped_price_or_trade_tables(indexes))
        self.assertFalse(migrate.sql_indexes_dropped_price_or_trade_tables(prices))
        self.assertFalse(migrate.sql_recreates_dropped_price_or_trade_tables(manifests))
        self.assertFalse(migrate.sql_indexes_dropped_price_or_trade_tables(manifests))

    def test_pending_create_is_refused_without_a_database_write(self) -> None:
        import db.migrate as migrate

        fake = _FakeConnection()
        original = migrate.connect
        migrate.connect = lambda allow_nonlocal=False: fake
        stderr = io.StringIO()
        try:
            with contextlib.redirect_stderr(stderr):
                with self.assertRaises(SystemExit) as caught:
                    migrate.main()
        finally:
            migrate.connect = original
        self.assertEqual(caught.exception.code, 2)
        message = stderr.getvalue()
        self.assertIn("raw.polymarket_nba_prices", message)
        self.assertIn("raw.polymarket_nba_trades", message)
        self.assertIn("query.catalog.connect()", message)
        blob = "\n".join(fake.statements).lower()
        self.assertNotIn("polymarket_nba_prices", blob)
        self.assertNotIn("polymarket_nba_trades", blob)
        self.assertTrue(fake.closed)

    def test_recorded_price_trade_migration_is_not_executed_again(self) -> None:
        import db.migrate as migrate

        path = ROOT / "db" / "migrations" / "001_raw_polymarket_nba.sql"
        fake = _FakeConnection([(path.name, migrate.file_checksum(path))])
        original = migrate.connect
        migrate.connect = lambda allow_nonlocal=False: fake
        try:
            applied = migrate.apply_migrations(include_indexes=False)
        finally:
            migrate.connect = original
        self.assertNotIn(path.name, applied)
        blob = "\n".join(fake.statements).lower()
        self.assertNotIn("polymarket_nba_prices", blob)
        self.assertNotIn("polymarket_nba_trades", blob)

    def test_importer_migrate_command_returns_2_before_create(self) -> None:
        import db.migrate as migrate
        import ingestion.huggingface_polymarket_nba as importer

        def refuse(*_args: object, **_kwargs: object) -> list[str]:
            raise migrate.DroppedTableMigrationError(
                "Migration 001_raw_polymarket_nba.sql would recreate "
                "raw.polymarket_nba_prices or raw.polymarket_nba_trades."
            )

        original = importer.apply_migrations
        importer.apply_migrations = refuse
        stderr = io.StringIO()
        try:
            with contextlib.redirect_stderr(stderr):
                code = importer.main(["migrate"])
        finally:
            importer.apply_migrations = original
        self.assertEqual(code, 2)
        self.assertIn("raw.polymarket_nba_prices", stderr.getvalue())

    def test_index_migration_is_refused_before_create_index(self) -> None:
        import db.migrate as migrate

        prices = ROOT / "db" / "migrations" / "001_raw_polymarket_nba.sql"
        indexes = ROOT / "db" / "migrations" / "002_raw_polymarket_nba_indexes.sql"
        fake = _FakeConnection([(prices.name, migrate.file_checksum(prices))])
        original_connect = migrate.connect
        original_argv = sys.argv
        migrate.connect = lambda allow_nonlocal=False: fake
        sys.argv = ["migrate.py", "--include-indexes"]
        stderr = io.StringIO()
        try:
            with self.assertRaises(migrate.DroppedTableMigrationError) as direct:
                migrate.apply_migrations(include_indexes=True)
            with contextlib.redirect_stderr(stderr):
                with self.assertRaises(SystemExit) as caught:
                    migrate.main()
        finally:
            migrate.connect = original_connect
            sys.argv = original_argv
        self.assertIn("CREATE INDEX", str(direct.exception))
        self.assertIn("query.catalog.connect()", str(direct.exception))
        self.assertEqual(caught.exception.code, 2)
        self.assertIn("002_raw_polymarket_nba_indexes.sql", stderr.getvalue())
        blob = "\n".join(fake.statements).lower()
        self.assertNotIn("create index", blob)
        self.assertNotIn("polymarket_nba_prices", blob)
        self.assertNotIn("polymarket_nba_trades", blob)
        self.assertTrue(indexes.is_file())

    def test_create_all_metadata_has_no_dropped_price_or_trade_models(self) -> None:
        import db.models as models
        from db.models import Base

        active = {f"{table.schema}.{table.name}" for table in Base.metadata.tables.values()}
        self.assertNotIn("raw.polymarket_nba_prices", active)
        self.assertNotIn("raw.polymarket_nba_trades", active)
        self.assertIn("raw.polymarket_nba_events", active)
        self.assertIn("raw.polymarket_nba_markets", active)
        self.assertFalse(hasattr(models, "PolymarketNbaPrice"))
        self.assertFalse(hasattr(models, "PolymarketNbaTrade"))
        self.assertFalse(hasattr(models, "DroppedLandingBase"))
        historical = (ROOT / "db" / "migrations" / "001_raw_polymarket_nba.sql").read_text(encoding="utf-8")
        self.assertIn("CREATE TABLE IF NOT EXISTS raw.polymarket_nba_prices", historical)
        self.assertIn("CREATE TABLE IF NOT EXISTS raw.polymarket_nba_trades", historical)

    def test_direct_import_and_export_calls_do_not_query_dropped_tables(self) -> None:
        import db.migrate as migrate
        import ingestion.huggingface_polymarket_nba as importer
        import ingestion.polymarket_nba_lake as lake

        class ExplodingConnection:
            def cursor(self) -> None:
                raise AssertionError("a database cursor was opened")

        exploding = ExplodingConnection()
        cases = {
            "run_import": lambda: importer.run_import(dry_run=False, skip_download=True),
            "validate_import": importer.validate_import,
            "import_large_file": lambda: importer.import_large_file(
                exploding, 1, {"dataset_group": "prices"}
            ),
            "count_loaded_prices": lambda: importer.count_loaded(exploding, "prices", "prices.parquet"),
            "count_loaded_trades": lambda: importer.count_loaded(exploding, "trades", "trades.parquet"),
            "delete_file_rows": lambda: importer.delete_file_rows(exploding, "trades", "trades.parquet"),
            "export_all": lake.export_all,
            "export_kind_prices": lambda: lake.export_kind("prices"),
            "export_kind_trades": lambda: lake.export_kind("trades"),
            "export_partition": lambda: lake.export_partition(
                exploding, "prices", "polymarket_nba_prices_2023_12"
            ),
            "lake_validate": lake.validate,
            "grouped_postgres": lambda: lake.grouped_postgres(exploding, "prices"),
            "list_partitions": lambda: lake.list_partitions(exploding, "trades"),
        }
        for name, call in cases.items():
            with self.subTest(call=name):
                with self.assertRaises(migrate.LegacyPriceTradeTableError) as caught:
                    call()
                message = str(caught.exception)
                self.assertIn("raw.polymarket_nba_prices", message)
                self.assertIn("query.catalog.connect()", message)

        class EventCursor:
            def __init__(self) -> None:
                self.sql = ""

            def __enter__(self) -> "EventCursor":
                return self

            def __exit__(self, *_args: object) -> bool:
                return False

            def execute(self, sql: str, _params: tuple[object, ...] | None = None) -> None:
                self.sql = sql

            def fetchone(self) -> tuple[int]:
                return (3,)

        cursor = EventCursor()

        class EventConnection:
            def cursor(self) -> EventCursor:
                return cursor

        self.assertEqual(importer.count_loaded(EventConnection(), "events", "data/events.parquet"), 3)
        self.assertIn("raw.polymarket_nba_events", cursor.sql)
        self.assertNotIn("polymarket_nba_prices", cursor.sql)
        self.assertNotIn("polymarket_nba_trades", cursor.sql)


def _without_storage_env():
    previous = os.environ.pop("TRADELAB_LAKE_STORAGE", None)

    def restore() -> None:
        if previous is None:
            os.environ.pop("TRADELAB_LAKE_STORAGE", None)
        else:
            os.environ["TRADELAB_LAKE_STORAGE"] = previous

    return previous, restore


class StorageSelectionTests(unittest.TestCase):
    def test_omitted_storage_defaults_to_gcs_and_rejects_env_auto(self) -> None:
        _previous, restore = _without_storage_env()
        try:
            self.assertEqual(catalog._lake_storage(None), "gcs")
            self.assertEqual(catalog._lake_storage("gcs"), "gcs")
            self.assertEqual(catalog._lake_storage("auto"), "auto")
            os.environ["TRADELAB_LAKE_STORAGE"] = "auto"
            with self.assertRaises(ValueError) as caught:
                catalog._lake_storage(None)
            self.assertIn("default is gcs", str(caught.exception))
            self.assertEqual(catalog._lake_storage("auto"), "auto")
            os.environ["TRADELAB_LAKE_STORAGE"] = "local"
            self.assertEqual(catalog._lake_storage(None), "local")
        finally:
            restore()

    def test_default_connect_records_gcs_without_fallback(self) -> None:
        def fake_token() -> str:
            return "catalog-metadata-token"

        def fake_views(
            con: duckdb.DuckDBPyConnection,
            _prices: str,
            _trades: str,
            _revision: str,
        ) -> None:
            con.execute("CREATE VIEW prices AS SELECT 1 AS n")
            con.execute("CREATE VIEW trades AS SELECT 1 AS n")

        original_token = catalog.gcloud_access_token
        original_views = catalog.create_parquet_views
        catalog.gcloud_access_token = fake_token
        catalog.create_parquet_views = fake_views
        _previous, restore = _without_storage_env()
        connection = None
        try:
            connection = catalog.connect(attach_postgres=False, require_complete=False)
            meta = catalog.storage_metadata(connection)
            self.assertEqual(meta["backend"], "gcs")
            self.assertEqual(meta["revision"], REVISION)
            self.assertIs(meta["fallback"], False)
            visible = str(connection.execute("SELECT * FROM catalog_storage").fetchall())
            self.assertNotIn("catalog-metadata-token", visible)
            self.assertNotIn("ya29", visible)
        finally:
            catalog.gcloud_access_token = original_token
            catalog.create_parquet_views = original_views
            restore()
            if connection is not None:
                connection.close()

    def test_research_examples_do_not_pass_auto(self) -> None:
        call = re.compile(r"connect\s*\([^)]*storage\s*=\s*['\"]auto['\"]", re.DOTALL)
        for path in ROOT.rglob("*.py"):
            if "tests" in path.parts or "__pycache__" in path.parts:
                continue
            text = path.read_text(encoding="utf-8")
            self.assertIsNone(call.search(text), str(path))
        for relative in (
            "README.md",
            "docs/polymarket_nba_ingestion.md",
            "docs/polymarket_nba_lake.md",
            "docs/polymarket_nba_example_queries.sql",
        ):
            text = (ROOT / relative).read_text(encoding="utf-8")
            self.assertNotIn('connect(storage="auto")', text)
            self.assertNotIn("connect(storage='auto')", text)
            self.assertIn("gcs", text.lower())

    def test_auto_auth_failure_reports_local_fallback(self) -> None:
        def fail_token() -> str:
            raise RuntimeError("auth failed for test")

        original = catalog.gcloud_access_token
        catalog.gcloud_access_token = fail_token
        connection = None
        try:
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                _write_local_revision(root, REVISION)
                with _lake_root(root):
                    connection = catalog.connect(
                        attach_postgres=False,
                        require_complete=True,
                        storage="auto",
                    )
                    meta = catalog.storage_metadata(connection)
                    self.assertEqual(meta["backend"], "local")
                    self.assertIs(meta["fallback"], True)
                    self.assertEqual(meta["revision"], REVISION)
                    self.assertEqual(connection.execute("SELECT count(*) FROM prices").fetchone(), (1,))
                    self.assertEqual(connection.execute("SELECT count(*) FROM trades").fetchone(), (1,))
                    self.assertNotEqual(meta["backend"], "gcs")
        finally:
            catalog.gcloud_access_token = original
            if connection is not None:
                connection.close()

    def test_gcs_failures_do_not_open_a_present_local_revision(self) -> None:
        original_token = catalog.gcloud_access_token
        original_text = catalog._gcs_manifest_text
        original_views = catalog.create_parquet_views

        def fail_token() -> str:
            raise RuntimeError("auth failed for test")

        def views_must_not_open(*_args: object, **_kwargs: object) -> None:
            raise AssertionError("parquet views opened after a GCS failure")

        try:
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                _write_local_revision(root, REVISION)
                catalog.gcloud_access_token = fail_token
                catalog.create_parquet_views = views_must_not_open
                with _lake_root(root):
                    with self.assertRaises(RuntimeError) as auth_failure:
                        catalog.connect(attach_postgres=False, require_complete=True, storage="gcs")
                self.assertIn("does not fall back", str(auth_failure.exception))

                catalog.gcloud_access_token = lambda: "catalog-metadata-token"
                catalog._gcs_manifest_text = lambda _con, _revision: "not-json"
                with _lake_root(root):
                    with self.assertRaises(catalog.GcsManifestError) as manifest_failure:
                        catalog.connect(attach_postgres=False, require_complete=True, storage="gcs")
                self.assertIn("not valid JSON", str(manifest_failure.exception))
        finally:
            catalog.gcloud_access_token = original_token
            catalog._gcs_manifest_text = original_text
            catalog.create_parquet_views = original_views


if __name__ == "__main__":
    unittest.main()
