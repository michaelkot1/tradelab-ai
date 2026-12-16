# TradeLab

Local research database and ingestion tools for historical prediction-market data.

Agents should query NBA and Polymarket data through `query.research.ResearchCatalog` or a reusable `query.session.ResearchSession`, not by opening GCS paths or attaching PostgreSQL themselves. Prefer a session for repeated queries (lazy GCS, one DuckDB connection). Opt-in experiment provenance is in `query.provenance_store`. See [../docs/research/research_access_layer.md](../docs/research/research_access_layer.md), [../docs/research/agent_usage.md](../docs/research/agent_usage.md), and the end-to-end demo `scripts/research_workflow_demo.py`. Crosswalk exceptions that stay out of verified queries are documented in [../docs/data_sources/nba_crosswalk_exceptions.md](../docs/data_sources/nba_crosswalk_exceptions.md).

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
