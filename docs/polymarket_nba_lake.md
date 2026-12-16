# Polymarket NBA Parquet lake

> Agents should query `polymarket.prices`, `polymarket.trades`, `polymarket.events`, and `polymarket.markets` through `query.research.ResearchCatalog`. The `gs://` paths below are the storage layout, not the research interface. See [../../docs/research/research_access_layer.md](../../docs/research/research_access_layer.md). The original `prices` and `trades` views remain.

Historical Polymarket NBA prices and trades for the pinned Hugging Face revision live in versioned Parquet files. DuckDB reads them through stable views. PostgreSQL keeps events, markets, import metadata, and the lake file manifests.

PostgreSQL no longer stores the price and trade rows. `raw.polymarket_nba_prices` and `raw.polymarket_nba_trades`, and their monthly partitions, were dropped without `CASCADE` after the Cloud Storage copy was validated. Events, markets, and the lake manifests remain. The local Parquet revision under `~/.tradelab/lake/` is a temporary backup and was not deleted.

## Order book limitation

The Hugging Face Polymarket NBA price history stores a sampled price for the first outcome token at minute or hourly fidelity. It does not contain a complete historical bid/ask order book, market depth, or queue position. Predictive backtests that assume fills at these prices are not proof that orders could have been executed, and they must not be presented as executable trading profitability.

The same limitation is stored on `raw.lake_datasets.notes` and in the Parquet schema metadata.

## Layout

The project directory is in iCloud Documents. macOS evicts large files there, and DuckDB cannot read an evicted file. The Parquet lake is stored outside iCloud:

```text
~/.tradelab/lake/raw/polymarket/nba/revision=a093af1820a6050f6d9c02f0282b56ca52b9acad/
  prices/source_season=<season>/month=<YYYY-MM>/part-000.parquet
  trades/source_season=<season>/month=<YYYY-MM>/part-000.parquet
```

The same revision is in Cloud Storage. `query.catalog.connect()` reads this prefix:

```text
gs://tradelab-data-lake/raw/polymarket/nba/revision=a093af1820a6050f6d9c02f0282b56ca52b9acad/
```

Bucket `tradelab-data-lake` is in project `tradelab-storage`, region `us-west1`, storage class `STANDARD`, with uniform bucket-level access and public access prevention enforced. It is private.

Future datasets use the same bucket and these prefixes. Do not invent empty placeholder objects. Upload only a validated revision directory:

```text
gs://tradelab-data-lake/raw/polymarket/...
gs://tradelab-data-lake/raw/kalshi/...
gs://tradelab-data-lake/raw/nba/...
gs://tradelab-data-lake/curated/polymarket/...
gs://tradelab-data-lake/curated/kalshi/...
gs://tradelab-data-lake/curated/nba/...
```

`raw` is the immutable exported revision. `curated` is for later derived datasets. Polymarket, Kalshi, and historical NBA each stay under their own prefix. The only uploaded dataset today is the Polymarket NBA revision above (97 Parquet files plus `EXPORT_COMPLETE.json` and `_progress.json`).

Set `TRADELAB_LAKE_ROOT` to use a different local directory. The path must not be an iCloud-synced folder. Set `TRADELAB_GCS_BUCKET` to override the bucket name.

`month` is the UTC calendar month of `timestamp_utc`. A new upstream revision gets a new `revision=` directory. This export does not overwrite an earlier revision. Parquet files use ZSTD compression.

The export read PostgreSQL, which held the complete imported copy at that time. Several original Hugging Face Parquet downloads are dataless on this Mac and were not used as the copy source.

## Columns

Price and trade Parquet files store the observation itself:

| Prices | Trades |
| --- | --- |
| `source_row_number` | `source_row_number` |
| `condition_id` | `transaction_hash` |
| `token_id` | `condition_id` |
| `fidelity` | `token_id` |
| `timestamp_utc` | `outcome` |
| `price` | `outcome_index` |
|  | `side` |
|  | `price` |
|  | `size` |
|  | `wallet` |
|  | `timestamp_utc` |

`source_row_number` is the 0-based index in the source season file. Together with `source_season`, it identifies the PostgreSQL row.

These fields are not repeated on every row:

- `source_filename`, listed in `raw.dataset_import_files` and `raw.lake_datasets.metadata`
- `source_revision`, stored on `raw.lake_datasets` and in the directory name
- `imported_at`, stored as `metadata.postgres_import_completed_at`
- `source_season`, stored as a hive partition and exposed by the DuckDB view

`timestamp_utc` is the only timestamp column. It is `timestamp[ns, UTC]`, decoded from PostgreSQL `timestamp_ns`. PostgreSQL `timestamp` and `timestamp_utc` are microsecond timestamps. The export keeps the nanosecond value and drops the duplicate timestamp columns only after a full comparison shows that `timestamp` equals `timestamp_utc` and equals `timestamp_ns` truncated to microseconds. Measured counts are in `reports/polymarket-nba/lake_validation.md`.

## Querying from DuckDB

```python
from query.catalog import connect

con = connect()
con.sql("""
    SELECT source_season, fidelity, count(*) AS observations,
           min(timestamp_utc) AS first_observation,
           max(timestamp_utc) AS last_observation
    FROM prices
    GROUP BY 1, 2
    ORDER BY 1, 2
""").show()
```

`connect()` opens an in-memory database, so several agents can query at once. There is no shared DuckDB file to lock. The views are:

| View | Source |
| --- | --- |
| `prices` | GCS Parquet revision, unless `storage='local'` |
| `trades` | GCS Parquet revision, unless `storage='local'` |
| `events` | `raw.polymarket_nba_events` in PostgreSQL, read-only |
| `markets` | `raw.polymarket_nba_markets` in PostgreSQL, read-only |

The price and trade views add `source_season`, `observation_month`, and `source_revision`. Agents do not need Parquet paths. `source_revision` is a constant for the pinned revision, not a column stored on every row.

```sql
SELECT m.event_title, m.question, p.fidelity, p.timestamp_utc, p.price
FROM markets AS m
JOIN prices AS p USING (condition_id)
WHERE m.market_type = 'moneyline'
  AND p.source_season = '2024-25'
  AND p.fidelity = 'minute'
ORDER BY p.timestamp_utc
LIMIT 20;
```

Filtering on `source_season` or `observation_month` skips Parquet files for other partitions.

PostgreSQL must be running for `events` and `markets`. Prices and trades can be queried with `connect(attach_postgres=False)` when only the Parquet views are needed. `connect()` defaults to GCS. GCS mode reads `EXPORT_COMPLETE.json` from the revision prefix in Cloud Storage and does not need the local lake. `connect(storage="local")` still requires the completion marker under `~/.tradelab/lake`. A missing, incomplete, or revision-mismatched GCS manifest raises `GcsManifestError` and does not open the local files.

Every connection exposes the backend it actually opened:

```sql
SELECT backend, revision, fallback FROM catalog_storage;
```

A GCS connection returns `backend = 'gcs'`, the pinned revision, and `fallback = false`. `storage="auto"` is an explicit development option, not the research default. If that call falls back, the same view returns `backend = 'local'` and `fallback = true`. `storage="gcs"` raises on auth or manifest failure and does not return a connection that read local Parquet.

## Manifests

`raw.dataset_imports` and `raw.dataset_import_files` still describe the Hugging Face files loaded into PostgreSQL. The importer uses those rows to resume, so the lake export does not rewrite them. `dataset_imports.metadata` records the lake path and validation status.

`raw.lake_datasets` and `raw.lake_files` describe the Parquet files: dataset name, source, revision, location, sha256, row count, byte size, season, UTC month, timestamp range, schema, and registration time.

Discover a dataset from those tables, not by scanning the bucket. `source_revision` is the immutable revision id. For this migration, `relative_path` is the `gs://` URI. The previous local path is `metadata.local_relative_path` on `raw.lake_datasets`, and `metadata.gcs_uri` repeats the object prefix. `raw.lake_files.relative_path` is the object URI of each Parquet file. `raw.dataset_imports.metadata.gcs_revision_uri` is the revision prefix, and `metadata.local_lake_revision_path` keeps the old local path. Row counts, checksums, and revision ids are unchanged.

Price Parquet columns are `source_row_number`, `condition_id`, `token_id`, `fidelity`, `timestamp_utc` (`timestamp[ns, UTC]`), and `price`. Trade Parquet columns add `transaction_hash`, `outcome`, `outcome_index`, `side`, `size`, and `wallet`. Both use ZSTD. Hive directories supply `source_season` and `month`.

## Google Cloud authentication

`gcloud` for this machine is `~/google-cloud-sdk/bin/gcloud` until that directory is on `PATH`.

```bash
export PATH="$HOME/google-cloud-sdk/bin:$PATH"
gcloud auth login
gcloud auth application-default login
gcloud config set project tradelab-storage
```

`connect()` loads DuckDB `httpfs` and creates a GCS secret. DuckDB 2.0 `CREATE SECRET (TYPE GCS, PROVIDER credential_chain)` reads an AWS profile, not Google application-default credentials, so the secret uses a bearer token from `gcloud auth print-access-token`. Each `connect()` asks gcloud again. The token is a bound parameter for that DuckDB session only. It is not cached in this process, and it is not written into the repository, docs, or shell history. Application-default credentials remain the login used by Google client libraries.

GCS access tokens expire after about an hour, and DuckDB does not refresh a bearer secret on its own. A connection that stays open should call `refresh_gcs` before the next cloud query. That helper fetches a new token once the current one is 45 minutes old.

```python
from query.catalog import connect, refresh_gcs

con = connect()  # default is gcs: gs://tradelab-data-lake/.../revision=a093af1820a6050f6d9c02f0282b56ca52b9acad
refresh_gcs(con)  # no-op until the token is 45 minutes old
refresh_gcs(con, force=True)  # replace the bearer token immediately
con = connect(storage="gcs")  # same GCS prefix, selected explicitly
con = connect(storage="local")  # development backup at ~/.tradelab/lake
```

`storage="auto"` is not the default and is not selected by `TRADELAB_LAKE_STORAGE`. Pass `storage="auto"` at the call site only when a development fallback is intentional. `TRADELAB_LAKE_STORAGE` may be `gcs` or `local`. Setting it to `auto` raises if `connect()` is called without `storage`.

## Verification

From a shell with `gcloud` on `PATH`. These commands only read.

```bash
REVISION=a093af1820a6050f6d9c02f0282b56ca52b9acad
LOCAL="$HOME/.tradelab/lake/raw/polymarket/nba/revision=$REVISION"
DEST="gs://tradelab-data-lake/raw/polymarket/nba/revision=$REVISION"

gcloud storage objects list "$DEST/**" --format="value(name)" | wc -l
gcloud storage buckets describe gs://tradelab-data-lake \
  --format="yaml(location,default_storage_class,uniform_bucket_level_access,public_access_prevention)"
```

Compare each object's `crc32c_hash` and `size` with a local CRC32C and byte size. A successful `gcloud storage rsync` is not checksum proof. `rsync` must not be run with `--delete-unmatched-destination-objects`.

Remote row counts for this revision are 82,904,046 prices and 10,052,314 trades. `connect()` can repeat them:

```sql
SELECT count(*), min(timestamp_utc), max(timestamp_utc) FROM prices;
SELECT count(*), min(timestamp_utc), max(timestamp_utc) FROM trades;
SELECT source_season, count(*) FROM prices GROUP BY 1 ORDER BY 1;
```

## Commands

From `tradelab-ai`:

```bash
python3 scripts/export_polymarket_nba_lake.py export
python3 scripts/export_polymarket_nba_lake.py validate
```

`export` and `validate` are the historical migration path. Both commands now exit immediately and do not query PostgreSQL. `export_all()` and `validate()` raise before any SQL against `raw.polymarket_nba_prices` or `raw.polymarket_nba_trades`. Those tables were dropped in the cutover below. Query prices and trades with `query.catalog.connect()`. While those tables still existed, a validated revision directory was left untouched and an interrupted export resumed from the last finished PostgreSQL partition.

## Cutover

Cloud Storage is the Parquet location `connect()` reads. These statements were run without `CASCADE`:

```sql
DROP TABLE raw.polymarket_nba_prices;
DROP TABLE raw.polymarket_nba_trades;
```

Dropping each partitioned parent also dropped its monthly partitions. Events, markets, `raw.dataset_imports`, `raw.dataset_import_files`, `raw.lake_datasets`, and `raw.lake_files` were not dropped. `docs/polymarket_nba_example_queries.sql` queries events, markets, and lake metadata in PostgreSQL, and queries prices and trades through the DuckDB views from `query.catalog.connect()`. The local Parquet revision remains at `~/.tradelab/lake/raw/polymarket/nba/revision=a093af1820a6050f6d9c02f0282b56ca52b9acad/` as a temporary backup. Objects in `gs://tradelab-data-lake/` were not deleted. Do not remove that local backup or the Cloud Storage objects unless that cleanup is approved separately.
