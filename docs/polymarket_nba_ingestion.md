# Hugging Face Polymarket NBA ingestion

> After import, query prices and trades through `query.research.ResearchCatalog`, not from the dropped PostgreSQL price tables. See [../../docs/research/research_access_layer.md](../../docs/research/research_access_layer.md).

This document describes the raw landing import of the public Hugging Face dataset
[epinnock/polymarket-nba](https://huggingface.co/datasets/epinnock/polymarket-nba)
into the local TradeLab PostgreSQL database.

## Source

| Field | Value |
| --- | --- |
| Source URL | `https://huggingface.co/datasets/epinnock/polymarket-nba` |
| Pinned revision | `a093af1820a6050f6d9c02f0282b56ca52b9acad` |
| Snapshot date | `2026-10-08` |
| License | `cc-by-4.0` |
| Local files | `data/external/huggingface/polymarket-nba/` |

The importer downloads the published Parquet files at that revision. It does not rebuild the dataset from Polymarket APIs and does not run `build.py`.

Downloaded Parquet files are kept locally and ignored by Git through `data/external/`.

## Database

The importer connects to the local TradeLab database using `POSTGRES_DB`, `POSTGRES_USER`, and `POSTGRES_PASSWORD` from `.env`.

Default host and port are `127.0.0.1:55432`, which is the Compose mapping for the `tradelab-postgres` container. The connection is refused if the database name is not `tradelab`, if the host is not local, or if the local port is not `55432`, unless a future explicit override is added.

Credentials are never written to logs or reports.

The Compose port mapping was corrected from container port `5433` to PostgreSQL's listening port `5432`, so host connections on `55432` reach the existing TradeLab database. The database volume was preserved.

## Tables

The importer loaded rows into a source-specific raw layer:

- `raw.polymarket_nba_events` (still in PostgreSQL)
- `raw.polymarket_nba_markets` (still in PostgreSQL)
- `raw.polymarket_nba_prices` (landing table, dropped after the GCS cutover)
- `raw.polymarket_nba_trades` (landing table, dropped after the GCS cutover)
- `raw.dataset_imports` (still in PostgreSQL)
- `raw.dataset_import_files` (still in PostgreSQL)

Schema changes are applied by `db/migrate.py` from `db/migrations/`.

`001_raw_polymarket_nba.sql` created the raw tables. Price and trade tables were partitioned by month on `timestamp_utc`. Those two parents and their monthly partitions were later dropped without `CASCADE`, after the Cloud Storage copy was validated. They are not the current query interface.

`002_raw_polymarket_nba_indexes.sql` created query indexes after the bulk load. That file records the indexes that existed on the dropped tables.

`db/models.py` no longer maps `raw.polymarket_nba_prices` or `raw.polymarket_nba_trades`, so `Base.metadata.create_all()` cannot recreate them. The historical columns remain in `db/migrations/001_raw_polymarket_nba.sql`. Bulk loading used PostgreSQL `COPY`, not ORM inserts. Current price and trade reads go through `query.catalog.connect()`.

Original source identifiers are preserved. Nested `tags`, `outcomes`, `token_ids`, and `final_prices` are stored as PostgreSQL arrays. Original timestamp strings and source timestamps are kept, and UTC timestamp columns are stored alongside them.

Price and trade rows also stored `source_season`, `source_filename`, and `source_row_number`. The primary key on those PostgreSQL tables was the source file position, not `transaction_hash`. Parquet keeps `source_row_number` and the `source_season` hive partition. `source_filename` is listed on the import and lake manifests rather than repeated on every Parquet row.

Foreign keys are not enforced, so orphaned source rows would be kept and reported.

## Commands

Run these from the `tradelab-ai` directory.

```bash
python3 scripts/import_huggingface_polymarket_nba.py download
python3 scripts/import_huggingface_polymarket_nba.py dry-run
python3 scripts/import_huggingface_polymarket_nba.py import --resume
python3 scripts/import_huggingface_polymarket_nba.py resume
python3 scripts/import_huggingface_polymarket_nba.py status
python3 scripts/import_huggingface_polymarket_nba.py validate
python3 scripts/import_huggingface_polymarket_nba.py all
```

`import`, `resume`, `validate`, and `all` exit immediately and do not query `raw.polymarket_nba_prices` or `raw.polymarket_nba_trades`. Calling `run_import()` without `dry_run=True`, or `validate_import()`, raises the same refusal before any of that SQL. Those tables were dropped after the Cloud Storage copy. Query prices and trades with `query.catalog.connect()`. `download`, `dry-run`, and `status` still run. `migrate` still applies pending SQL migrations that are not already recorded. A pending script that would `CREATE` those tables, or `CREATE INDEX` on them (`002_raw_polymarket_nba_indexes.sql`), exits with status 2 before that statement. `db/migrate.py` uses the same refusal.

Before that cutover, `import` and `resume` skipped files that had already completed with the same checksum and row count. An interrupted price or trade file continued from the last committed source row.

`dry-run` inspects the local Parquet files and writes `reports/polymarket-nba/dry_run_inspection.json` without writing market data.

## Reports

- `reports/polymarket-nba/source_metadata.json`
- `reports/polymarket-nba/import_manifest.json`
- `reports/polymarket-nba/validation_report.json`
- `reports/polymarket-nba/validation_report.md`
- `reports/polymarket-nba/import.log`

## Limitations preserved by the import

- Price history contains the first outcome token for each market. Opposite-token prices are not generated.
- Missing timestamps are not filled with invented prices.
- Minute fidelity does not guarantee one observation for every minute.
- Trade history may be `complete`, `capped`, or `none`. `markets.trades_coverage` preserves that status.
- `transaction_hash` is not treated as a unique trade identifier.
- One market has an empty `condition_id` and empty token lists. That row is preserved.

## Parquet lake

Prices and trades were exported to versioned Parquet. The export script itself did not drop the PostgreSQL price and trade tables. After the Cloud Storage copy was validated, `raw.polymarket_nba_prices` and `raw.polymarket_nba_trades` were dropped. Events, markets, and the import manifests remain in PostgreSQL.

Query historical prices and trades with `query.catalog.connect()`. That reads

`gs://tradelab-data-lake/raw/polymarket/nba/revision=a093af1820a6050f6d9c02f0282b56ca52b9acad/`.

The same revision under `~/.tradelab/lake/` is a temporary local backup. `connect()` and `connect(storage="gcs")` read GCS. `connect(storage="local")` reads the backup. `storage="auto"` is not the default; a caller passes it only for an explicit development fallback. See [polymarket_nba_lake.md](polymarket_nba_lake.md) for the directory layout, the timestamp columns, and the DuckDB views.

The Hugging Face price history is not a complete bid/ask order book. Backtests that fill at these prices are not proof of executable trading profitability.

## Example queries

Maintained statements are in [polymarket_nba_example_queries.sql](polymarket_nba_example_queries.sql).

Events, markets, and lake metadata run in PostgreSQL. Prices and trades run through the DuckDB catalog against GCS. The catalog attaches PostgreSQL read-only, so a price-to-market join is a DuckDB join of the `prices` view to the `markets` view, not a query against the dropped price table.

```python
from query.catalog import connect

con = connect()
con.execute(
    """
    SELECT source_season, fidelity, count(*) AS observations,
           min(timestamp_utc) AS first_observation,
           max(timestamp_utc) AS last_observation
    FROM prices
    GROUP BY source_season, fidelity
    ORDER BY source_season, fidelity
    """
).fetchall()
```
