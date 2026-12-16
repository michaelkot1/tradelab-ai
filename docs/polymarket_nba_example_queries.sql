-- Prefer query.research.ResearchCatalog. prices and trades remain valid view names.
-- Example queries for the Hugging Face Polymarket NBA dataset.
--
-- Source: https://huggingface.co/datasets/epinnock/polymarket-nba
-- Pinned revision: a093af1820a6050f6d9c02f0282b56ca52b9acad
-- Snapshot date: 2026-10-08
-- License: cc-by-4.0
--
-- The importer landed this revision in PostgreSQL. The Parquet export copied
-- prices and trades from those landing tables, because several original
-- Hugging Face downloads are dataless on this Mac and were not the copy source.
-- After the Cloud Storage copy was validated, these tables were dropped
-- without CASCADE:
--   raw.polymarket_nba_prices
--   raw.polymarket_nba_trades
-- Do not query them. The statements below do not.
--
-- Three copies, and which one these statements use:
--
-- 1. PostgreSQL metadata, still current. Run the first section in psql or
--    through ingestion.db.connect. Events, markets, import manifests, and
--    lake manifests stay here:
--      raw.polymarket_nba_events
--      raw.polymarket_nba_markets
--      raw.dataset_imports, raw.dataset_import_files
--      raw.lake_datasets, raw.lake_files
--
-- 2. GCS Parquet, the supported store for historical prices and trades.
--    Run the second section on a DuckDB connection from query/catalog.py:
--      from query.catalog import connect, refresh_gcs
--      con = connect()
--      con.execute("<statement>").fetchall()
--    connect() creates views:
--      prices, trades  -> gs://tradelab-data-lake/raw/polymarket/nba/revision=a093af1820a6050f6d9c02f0282b56ca52b9acad/
--      events, markets -> the PostgreSQL tables above, attached read-only
--    A price-to-market join is one DuckDB statement over those views.
--    It is not a SQL statement you can run in psql.
--    Each connect() asks gcloud for a new GCS bearer token. On a connection
--    that stays open, call refresh_gcs(con) before the next cloud query.
--    refresh_gcs(con, force=True) replaces the token immediately.
--    Filter prices and trades on source_season or observation_month so DuckDB
--    can skip other hive partitions.
--
-- 3. Temporary local Parquet backup, not the supported query path:
--      ~/.tradelab/lake/raw/polymarket/nba/revision=a093af1820a6050f6d9c02f0282b56ca52b9acad/
--    connect(storage="local") reads that directory. connect() without
--    storage, and connect(storage="gcs"), read the GCS prefix in (2).
--    The default is gcs. storage="auto" is not implicit: pass it only when
--    a development fallback is intentional. After connect(), catalog_storage
--    reports backend, revision, and fallback. A GCS failure under
--    storage="gcs" raises and does not open the local files.
--
-- Limitations preserved from the import:
-- Price history is a sampled price for the first outcome token at minute or
-- hourly fidelity. Opposite-token prices are not generated. There is no
-- historical bid/ask book, depth, or queue. A backtest that fills at these
-- prices is not proof of executable profit.
-- Missing timestamps are not filled. Minute fidelity is not one row per minute.
-- Parquet timestamp_utc is timestamp[ns, UTC], taken from PostgreSQL
-- timestamp_ns. The extra PostgreSQL timestamp columns matched timestamp_utc
-- at microsecond resolution, so they are not stored on every Parquet row.
-- source_row_number is the 0-based index in the source season file.
-- source_filename is on the import and lake manifests, not on every price or
-- trade row. The views add source_season, observation_month, and source_revision.
-- markets.trades_coverage is complete, capped, or none.
-- transaction_hash is not unique and is not a primary key.
-- One market has an empty condition_id and empty token lists. That row is kept.


-- ---------------------------------------------------------------------------
-- PostgreSQL. Events, markets, and lake metadata.
-- ---------------------------------------------------------------------------

SELECT event_id, slug, title, is_game, start_date_utc, volume
FROM raw.polymarket_nba_events
WHERE is_game
ORDER BY start_date_utc
LIMIT 20;

SELECT condition_id, question, market_type, season, outcomes, token_ids, final_prices, winner, trades_coverage
FROM raw.polymarket_nba_markets
WHERE market_type = 'moneyline'
LIMIT 20;

SELECT dataset_name, source_revision, relative_path, row_count, file_count, status
FROM raw.lake_datasets
ORDER BY dataset_name;

SELECT d.dataset_name, f.source_season, count(*) AS files, sum(f.row_count) AS rows
FROM raw.lake_files AS f
JOIN raw.lake_datasets AS d ON d.dataset_id = f.dataset_id
GROUP BY d.dataset_name, f.source_season
ORDER BY d.dataset_name, f.source_season;


-- ---------------------------------------------------------------------------
-- DuckDB catalog. Historical prices and trades on GCS.
-- Run only after connect() from query.catalog. Not PostgreSQL.
-- ---------------------------------------------------------------------------

SELECT source_season, fidelity, count(*) AS observations,
       min(timestamp_utc) AS first_observation,
       max(timestamp_utc) AS last_observation
FROM prices
GROUP BY source_season, fidelity
ORDER BY source_season, fidelity;

SELECT m.event_title, m.question, p.fidelity, p.timestamp_utc, p.price, p.source_revision
FROM markets AS m
JOIN prices AS p USING (condition_id)
WHERE m.market_type = 'moneyline'
  AND p.source_season = '2024-25'
  AND p.fidelity = 'minute'
ORDER BY p.timestamp_utc
LIMIT 20;

SELECT source_season, count(*) AS trades, min(timestamp_utc), max(timestamp_utc)
FROM trades
GROUP BY source_season
ORDER BY source_season;

SELECT t.transaction_hash, t.condition_id, t.outcome, t.side, t.price, t.size, t.timestamp_utc, m.trades_coverage
FROM trades AS t
JOIN markets AS m USING (condition_id)
WHERE m.trades_coverage = 'capped'
  AND t.source_season = '2024-25'
LIMIT 20;
