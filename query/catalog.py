"""DuckDB views over the Polymarket NBA Parquet lake and PostgreSQL metadata.

Agents should use :func:`connect` instead of opening Parquet paths themselves.
``prices`` and ``trades`` read versioned Parquet files. ``events`` and ``markets``
read the PostgreSQL tables, which remain the relational source of truth.

The price history is a sampled first-outcome price. It is not a bid/ask order
book, and a backtest that fills at these prices is not proof of executable profit.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import time
from pathlib import Path
from typing import Any
from weakref import WeakKeyDictionary

import duckdb

from ingestion.db import connection_settings
from ingestion.huggingface_polymarket_nba import REVISION

ORDER_BOOK_LIMITATION = (
    "The Hugging Face Polymarket NBA price history stores a sampled price for the "
    "first outcome token at minute or hourly fidelity. It does not contain a complete "
    "historical bid/ask order book, market depth, or queue position. "
    "Predictive backtests that assume fills at these prices are not proof that orders "
    "could have been executed, and they must not be presented as executable trading profitability."
)

# Private historical lake. Override with TRADELAB_GCS_BUCKET when a later bucket is used.
GCS_BUCKET = "tradelab-data-lake"
LAKE_STORAGES = {"gcs", "local", "auto"}
# GCS access tokens last about an hour. Refresh the DuckDB secret before that.
GCS_TOKEN_REFRESH_AFTER_SECONDS = 45 * 60
# Connection -> monotonic time when its bearer token was installed. Not the token.
_gcs_token_issued_at: WeakKeyDictionary[duckdb.DuckDBPyConnection, float] = WeakKeyDictionary()
MANIFEST_NAME = "EXPORT_COMPLETE.json"
# Fields written when a revision is validated. A manifest without them is incomplete.
REQUIRED_MANIFEST_FIELDS = ("revision", "validated_at", "price_rows", "trade_rows")


class GcsManifestError(RuntimeError):
    """The GCS completion manifest is missing, incomplete, or does not match the revision."""


class LocalLakeError(RuntimeError):
    """Local mode was asked for a revision that is not on the local lake."""


def lake_storage_root() -> Path:
    """Directory that holds ``raw/polymarket/nba/revision=...``.

    The project lives in iCloud Documents. macOS evicts large files there and
    DuckDB then cannot read them. The lake stays under the home directory,
    outside iCloud, unless ``TRADELAB_LAKE_ROOT`` points somewhere else.
    """

    override = os.environ.get("TRADELAB_LAKE_ROOT")
    if override:
        return Path(override).expanduser().resolve()
    return (Path.home() / ".tradelab" / "lake").resolve()


def revision_dir(revision: str = REVISION) -> Path:
    return lake_storage_root() / "raw" / "polymarket" / "nba" / f"revision={revision}"


def complete_marker(revision: str = REVISION) -> Path:
    return revision_dir(revision) / "EXPORT_COMPLETE.json"


def parquet_glob(revision: str, dataset: str) -> str:
    return (revision_dir(revision) / dataset / "**" / "*.parquet").as_posix()


def gcs_bucket() -> str:
    return os.environ.get("TRADELAB_GCS_BUCKET", GCS_BUCKET).strip()


def gcs_revision_uri(revision: str = REVISION) -> str:
    """Object prefix for one immutable Polymarket NBA revision. No trailing slash."""

    return f"gs://{gcs_bucket()}/raw/polymarket/nba/revision={revision}"


def gcs_parquet_glob(revision: str, dataset: str) -> str:
    return f"{gcs_revision_uri(revision)}/{dataset}/**/*.parquet"


def gcs_manifest_uri(revision: str) -> str:
    """Completion manifest for one revision. This object is the GCS validation gate."""

    return f"{gcs_revision_uri(revision)}/{MANIFEST_NAME}"


def parse_completion_manifest(text: str, revision: str, location: str) -> dict[str, Any]:
    """Check a completion manifest for this revision.

    ``revision`` is the pin from the caller or ``ingestion.huggingface_polymarket_nba.REVISION``.
    The manifest must name that same revision. PostgreSQL ``raw.lake_datasets`` records the
    same id after registration; this parser does not open a second metadata store.
    """

    try:
        payload = json.loads(text)
    except json.JSONDecodeError as exc:
        raise GcsManifestError(
            f"GCS completion manifest at {location} is not valid JSON."
        ) from exc
    if not isinstance(payload, dict):
        raise GcsManifestError(
            f"GCS completion manifest at {location} is not a JSON object."
        )
    missing = [
        field
        for field in REQUIRED_MANIFEST_FIELDS
        if field not in payload or payload[field] is None or payload[field] == ""
    ]
    if missing:
        raise GcsManifestError(
            f"GCS completion manifest at {location} is incomplete. Missing {', '.join(missing)}."
        )
    manifest_revision = payload["revision"]
    if not isinstance(manifest_revision, str) or manifest_revision != revision:
        raise GcsManifestError(
            f"GCS completion manifest at {location} is for revision {manifest_revision!r}, "
            f"not {revision}."
        )
    validated_at = payload["validated_at"]
    if not isinstance(validated_at, str):
        raise GcsManifestError(
            f"GCS completion manifest at {location} has an invalid validated_at."
        )
    for field in ("price_rows", "trade_rows"):
        value = payload[field]
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise GcsManifestError(
                f"GCS completion manifest at {location} has an invalid {field}."
            )
    return payload


def _gcs_manifest_text(con: duckdb.DuckDBPyConnection, revision: str) -> str:
    uri = gcs_manifest_uri(revision)
    try:
        row = con.execute("SELECT content FROM read_text(?)", [uri]).fetchone()
    except duckdb.Error as exc:
        detail = str(exc).lower()
        if "404" in detail or "not found" in detail:
            raise GcsManifestError(f"GCS completion manifest is missing at {uri}.") from exc
        raise GcsManifestError(
            f"Could not read the GCS completion manifest at {uri}."
        ) from exc
    if row is None or row[0] is None or str(row[0]).strip() == "":
        raise GcsManifestError(f"GCS completion manifest is missing at {uri}.")
    return str(row[0])


def read_gcs_manifest(con: duckdb.DuckDBPyConnection, revision: str) -> dict[str, Any]:
    """Read and validate ``EXPORT_COMPLETE.json`` for ``revision`` from GCS."""

    uri = gcs_manifest_uri(revision)
    return parse_completion_manifest(_gcs_manifest_text(con, revision), revision, uri)


def require_local_export(revision: str) -> Path:
    """Require the local completion marker. Does not look at GCS."""

    marker = complete_marker(revision)
    if not marker.is_file():
        raise LocalLakeError(
            f"No local Parquet revision {revision} at {marker.parent}. "
            f"Expected completion marker {marker.name}. Local mode does not read GCS."
        )
    return marker


def gcloud_executable() -> str:
    override = os.environ.get("GCLOUD_BIN")
    if override:
        return override
    found = shutil.which("gcloud")
    if found:
        return found
    default = Path.home() / "google-cloud-sdk" / "bin" / "gcloud"
    if default.is_file():
        return str(default)
    raise RuntimeError(
        "gcloud is not on PATH. Install the Cloud SDK, then run `gcloud auth login`."
    )


def gcloud_access_token() -> str:
    """Short-lived token for the active gcloud user. The token is not written to disk."""

    completed = subprocess.run(
        [gcloud_executable(), "auth", "print-access-token"],
        check=False,
        capture_output=True,
        text=True,
    )
    token = completed.stdout.strip()
    if completed.returncode != 0 or not token:
        detail = "gcloud auth print-access-token failed"
        if completed.stderr.strip():
            detail = completed.stderr.strip().splitlines()[-1]
        raise RuntimeError(
            f"{detail}. Run `gcloud auth login` with an account that can read the lake bucket."
        )
    return token


def configure_gcs(con: duckdb.DuckDBPyConnection) -> None:
    """Load httpfs and authenticate GCS with the current gcloud user.

    DuckDB 2.0's ``PROVIDER credential_chain`` for ``TYPE GCS`` reads an AWS
    profile, not Google application-default credentials. The bearer token comes
    from ``gcloud auth print-access-token`` and is passed as a bound parameter.
    """

    try:
        con.execute("LOAD httpfs")
    except duckdb.Error:
        con.execute("INSTALL httpfs")
        con.execute("LOAD httpfs")
    token = gcloud_access_token()
    try:
        con.execute(
            "CREATE OR REPLACE SECRET tradelab_gcs (TYPE GCS, PROVIDER config, BEARER_TOKEN ?)",
            [token],
        )
    except duckdb.Error:
        con.execute(
            "CREATE SECRET tradelab_gcs (TYPE GCS, PROVIDER config, BEARER_TOKEN ?)",
            [token],
        )
    _gcs_token_issued_at[con] = time.monotonic()


def refresh_gcs(con: duckdb.DuckDBPyConnection, *, force: bool = False) -> bool:
    """Install a fresh GCS bearer token on an already-open connection.

    ``connect()`` always asks ``gcloud`` for a new token and does not keep one
    for the life of the process. DuckDB does not refresh that secret later.
    Call this before the next cloud query when a connection stays open. A token
    younger than 45 minutes is left in place unless ``force`` is true. The
    token itself is not stored on the connection.
    """

    issued = _gcs_token_issued_at.get(con)
    if (
        not force
        and isinstance(issued, float)
        and (time.monotonic() - issued) < GCS_TOKEN_REFRESH_AFTER_SECONDS
    ):
        return False
    configure_gcs(con)
    return True


def sql_quote(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _prices_select(glob: str, revision: str) -> str:
    return f"""
        SELECT
            source_row_number,
            condition_id,
            token_id,
            fidelity,
            timestamp_utc,
            price,
            "source_season" AS source_season,
            "month" AS observation_month,
            {sql_quote(revision)} AS source_revision
        FROM read_parquet({sql_quote(glob)}, hive_partitioning = true)
    """


def _trades_select(glob: str, revision: str) -> str:
    return f"""
        SELECT
            source_row_number,
            transaction_hash,
            condition_id,
            token_id,
            outcome,
            outcome_index,
            side,
            price,
            size,
            wallet,
            timestamp_utc,
            "source_season" AS source_season,
            "month" AS observation_month,
            {sql_quote(revision)} AS source_revision
        FROM read_parquet({sql_quote(glob)}, hive_partitioning = true)
    """


def create_parquet_views(
    con: duckdb.DuckDBPyConnection,
    prices_glob: str,
    trades_glob: str,
    revision: str,
) -> None:
    con.execute("SET TimeZone = 'UTC'")
    con.execute(f"CREATE VIEW prices AS {_prices_select(prices_glob, revision)}")
    con.execute(f"CREATE VIEW trades AS {_trades_select(trades_glob, revision)}")


def _attach_postgres(con: duckdb.DuckDBPyConnection) -> None:
    try:
        con.execute("LOAD postgres")
    except duckdb.Error:
        con.execute("INSTALL postgres")
        con.execute("LOAD postgres")
    settings = connection_settings()
    dsn = (
        f"host={settings['host']} port={settings['port']} dbname={settings['dbname']} "
        f"user={settings['user']} password={settings['password']}"
    )
    con.execute("ATTACH ? AS pg (TYPE postgres, READ_ONLY)", [dsn])


def _lake_storage(storage: str | None) -> str:
    """Resolve the lake backend.

    Omitted ``storage`` defaults to GCS. ``TRADELAB_LAKE_STORAGE`` may select
    ``gcs`` or ``local``. ``auto`` is not taken from the environment: a local
    fallback happens only when the caller passes ``storage='auto'``.
    """

    if storage is None:
        chosen = os.environ.get("TRADELAB_LAKE_STORAGE", "gcs")
        if chosen == "auto":
            raise ValueError(
                "TRADELAB_LAKE_STORAGE=auto does not apply when storage is omitted. "
                "The default is gcs. Pass storage='auto' to allow a local fallback, "
                "or set TRADELAB_LAKE_STORAGE to 'gcs' or 'local'."
            )
    else:
        chosen = storage
    if chosen not in LAKE_STORAGES:
        raise ValueError("storage must be 'gcs', 'local', or 'auto'.")
    return chosen


def _open_local_parquet(con: duckdb.DuckDBPyConnection, revision: str, require_complete: bool) -> None:
    if require_complete:
        require_local_export(revision)
    create_parquet_views(
        con,
        parquet_glob(revision, "prices"),
        parquet_glob(revision, "trades"),
        revision,
    )


def _open_parquet(
    con: duckdb.DuckDBPyConnection,
    revision: str,
    storage: str,
    require_complete: bool,
) -> tuple[str, bool]:
    """Open Parquet views. Returns ``(backend, fallback)``.

    ``backend`` is ``gcs`` or ``local``. ``fallback`` is true only when
    ``storage='auto'`` opened the local revision after GCS failed.
    """

    if storage == "local":
        _open_local_parquet(con, revision, require_complete)
        return "local", False
    try:
        configure_gcs(con)
        if require_complete:
            read_gcs_manifest(con, revision)
        create_parquet_views(
            con,
            gcs_parquet_glob(revision, "prices"),
            gcs_parquet_glob(revision, "trades"),
            revision,
        )
        return "gcs", False
    except GcsManifestError:
        if storage == "gcs":
            raise
        _open_local_parquet(con, revision, require_complete)
        return "local", True
    except (duckdb.Error, OSError, RuntimeError) as exc:
        if storage == "gcs":
            raise RuntimeError(
                f"Could not open gs://{gcs_bucket()} for revision {revision}. "
                "GCS mode does not fall back to local Parquet files."
            ) from exc
        _open_local_parquet(con, revision, require_complete)
        return "local", True


def _record_storage(
    con: duckdb.DuckDBPyConnection,
    backend: str,
    revision: str,
    fallback: bool,
) -> None:
    """Attach the selected backend to the connection. No credentials are stored."""

    fallback_sql = "true" if fallback else "false"
    con.execute(
        f"""
        CREATE VIEW catalog_storage AS
        SELECT
            {sql_quote(backend)} AS backend,
            {sql_quote(revision)} AS revision,
            {fallback_sql} AS fallback
        """
    )


def storage_metadata(con: duckdb.DuckDBPyConnection) -> dict[str, object]:
    """Return ``backend``, ``revision``, and ``fallback`` for a catalog connection.

    ``backend`` is ``gcs`` or ``local``. ``fallback`` is true when ``storage='auto'``
    used the local revision after GCS authentication or the manifest failed.
    """

    row = con.execute("SELECT backend, revision, fallback FROM catalog_storage").fetchone()
    if row is None:
        raise RuntimeError("This connection has no catalog storage metadata.")
    return {"backend": row[0], "revision": row[1], "fallback": bool(row[2])}


def connect(
    revision: str | None = None,
    attach_postgres: bool = True,
    require_complete: bool = True,
    storage: str | None = None,
) -> duckdb.DuckDBPyConnection:
    """Open an in-memory DuckDB database with read-only ``prices``, ``trades``, ``events``, and ``markets`` views.

    The connection does not create a shared DuckDB file, so several agents can
    query at the same time. Parquet files are only read. By default those views
    read the GCS revision prefix. The revision is the ``revision`` argument or the
    pinned Hugging Face revision. The default storage is GCS. GCS mode then reads
    ``EXPORT_COMPLETE.json`` from that prefix and does not look at the local lake.
    ``storage='local'`` reads ``~/.tradelab/lake`` and its own completion marker.
    ``storage='auto'`` is explicit: it uses GCS and falls back to the local files
    if GCS authentication or the manifest fails. The ``catalog_storage`` view
    records ``backend``, ``revision``, and ``fallback``. A GCS failure requested
    with ``storage='gcs'`` raises and does not open the local files.
    PostgreSQL is attached read-only for events and markets.
    """

    pinned = revision or REVISION
    con = duckdb.connect(database=":memory:")
    try:
        con.execute("SET memory_limit = '4GB'")
        backend, fallback = _open_parquet(con, pinned, _lake_storage(storage), require_complete)
        _record_storage(con, backend, pinned, fallback)
        if attach_postgres:
            _attach_postgres(con)
            con.execute("CREATE VIEW events AS SELECT * FROM pg.raw.polymarket_nba_events")
            con.execute("CREATE VIEW markets AS SELECT * FROM pg.raw.polymarket_nba_markets")
    except Exception:
        con.close()
        raise
    return con


def connect_nba(
    nba_source_revision: str,
    nba_curated_revision: str,
    datasets: list[dict[str, object]],
    polymarket_revision: str | None = None,
    **kwargs: object,
) -> duckdb.DuckDBPyConnection:
    """Open Polymarket views, then NBA raw and curated views on the same in-memory connection.

    NBA views do not grant research approval. Read ``pg.raw.dataset_research_status``
    before using a column as a model feature.
    """

    from query.nba import create_nba_views

    connection = connect(revision=polymarket_revision, **kwargs)  # type: ignore[arg-type]
    create_nba_views(
        connection,
        source_revision=nba_source_revision,
        curated_revision=nba_curated_revision,
    )
    return connection


def attach_nba_views(
    con: duckdb.DuckDBPyConnection,
    source_revision: str | None = None,
    curated_revision: str | None = None,
) -> None:
    """Add read-only NBA views to an existing catalog connection.

    This does not replace ``prices``, ``trades``, ``events``, or ``markets``.
    Each call reads GCS or raises. It does not open a shared writable database.
    """

    from query.nba import create_nba_views

    create_nba_views(con, source_revision=source_revision, curated_revision=curated_revision)
