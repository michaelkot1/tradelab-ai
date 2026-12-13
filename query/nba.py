"""Read-only DuckDB views for one NBA lake revision.

Views are created on the caller's in-memory connection. They do not open a
shared writable DuckDB file. Game-clock columns stay numeric.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

from ingestion.nba.spec import physical_datasets, season_label
from query.catalog import configure_gcs, gcs_bucket, sql_quote

WORKSPACE = Path(__file__).resolve().parents[2]
PIN_PATH = WORKSPACE / "docs" / "data_sources" / "nba_source_pin.json"
DERIVED_SQL = Path(__file__).resolve().parents[1] / "ingestion" / "nba" / "publisher_sql"


def load_pin() -> dict[str, object]:
    if not PIN_PATH.is_file():
        raise FileNotFoundError(f"NBA source pin is not written yet: {PIN_PATH}")
    return json.loads(PIN_PATH.read_text(encoding="utf-8"))


def curated_glob(dataset_name: str, curated_revision: str, partitioned: bool) -> str:
    base = f"gs://{gcs_bucket()}/curated/nba/revision={curated_revision}/{dataset_name}"
    if partitioned:
        return f"{base}/**/*.parquet"
    return f"{base}/part-000.parquet"


def raw_glob(source_key: str, source_dataset: str, source_revision: str, partitioned: bool) -> str:
    base = f"gs://{gcs_bucket()}/raw/nba/revision={source_revision}/{source_key}/{source_dataset}"
    if partitioned:
        return f"{base}/**/*.parquet"
    return f"{base}/data.parquet"


def nba_view_sql(view_name: str, glob: str, revision_column: str, revision: str, partitioned: bool) -> str:
    hive = "hive_partitioning = true, hive_types = {'season': 'INTEGER'}" if partitioned else "hive_partitioning = false"
    return (
        f"CREATE VIEW {view_name} AS "
        f"SELECT *, {sql_quote(revision)} AS {revision_column} "
        f"FROM read_parquet({sql_quote(glob)}, {hive})"
    )


def create_nba_views(con, source_revision: str | None = None, curated_revision: str | None = None) -> None:
    pin = load_pin()
    source_revision = source_revision or str(pin["source_revision"])
    curated_revision = curated_revision or str(pin["curated_revision"])
    configure_gcs(con)
    con.execute("SET TimeZone = 'UTC'")
    for spec in physical_datasets():
        partitioned = bool(spec["season_partitioned"])
        curated = curated_glob(spec["dataset_name"], curated_revision, partitioned)
        raw = raw_glob(spec["source_key"], spec["source_dataset"], source_revision, partitioned)
        con.execute(nba_view_sql(spec["dataset_name"], curated, "curated_revision", curated_revision, partitioned))
        con.execute(nba_view_sql(f"raw_{spec['dataset_name']}", raw, "source_revision", source_revision, partitioned))
    _derived_views(con, source_revision)


def _derived_views(con, source_revision: str) -> None:
    if not DERIVED_SQL.is_dir():
        return
    for path in sorted(DERIVED_SQL.glob("*.sql")):
        sql = path.read_text(encoding="utf-8")
        sql = re.sub(
            r"https://basketball-data\.billmill\.org/nba/stats/player_season_stats/season=(\d+)/data\.parquet",
            lambda match: raw_glob("stats", "player_season_stats", source_revision, True).replace("**", f"season={match.group(1)}") + "/data.parquet"
            if False else
            f"gs://{gcs_bucket()}/raw/nba/revision={source_revision}/stats/player_season_stats/season={match.group(1)}/data.parquet",
            sql,
        )
        name = path.stem
        sql = sql.replace(f"CREATE VIEW {name} AS", f"CREATE VIEW nba_{name} AS", 1)
        con.execute(sql)


def example_queries() -> str:
    """Queries agents can copy. They do not scan a shared writable database."""

    return (WORKSPACE / "docs" / "data_sources" / "nba_example_queries.sql").read_text(encoding="utf-8")
