# TradeLab

Local research database and ingestion tools for historical prediction-market data.

## PostgreSQL

The local database runs from `compose.yaml`.

```bash
docker compose up -d
```

PostgreSQL is published on `127.0.0.1:55432` and uses the credentials in `.env`. The database name is `tradelab`.

## Hugging Face Polymarket NBA data

Events, markets, and import metadata from `epinnock/polymarket-nba` stay in the raw PostgreSQL schema. Prices and trades are not queried from PostgreSQL.

See [docs/polymarket_nba_ingestion.md](docs/polymarket_nba_ingestion.md) for the pinned revision, the original landing tables, and the import procedure. Example statements are in [docs/polymarket_nba_example_queries.sql](docs/polymarket_nba_example_queries.sql).

```bash
python3 scripts/import_huggingface_polymarket_nba.py status
```

`import`, `resume`, `validate`, and `scripts/export_polymarket_nba_lake.py` exit immediately. They do not query the dropped PostgreSQL price and trade tables. Prices and trades for that revision are queried through DuckDB from `gs://tradelab-data-lake`. `connect()` defaults to GCS. `connect(storage="local")` reads the temporary local backup. `storage="auto"` is an explicit development fallback, not the default. See [docs/polymarket_nba_lake.md](docs/polymarket_nba_lake.md).
