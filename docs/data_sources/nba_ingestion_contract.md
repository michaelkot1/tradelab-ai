# NBA data contract

> Query this lake through `query.research.ResearchCatalog`. Do not open the GCS paths below or attach PostgreSQL yourself. See [../../../docs/research/research_access_layer.md](../../../docs/research/research_access_layer.md).

**Status:** ingested 2026-12-12 under the rules below. Raw bytes stay immutable. Research approval stays blocked until an explicit approval row is recorded.

This contract is the canonical shape for the NBA lake. It defines paths, PostgreSQL metadata, field semantics, timestamp rules, the NBA–Polymarket game crosswalk, validation gates, and the catalog future agents must read.

**License decision, 2026-12-12.** The user confirmed `license_status = approved` for every in-scope physical dataset in the publisher NBA catalog. That decision does not set `data_quality_status`, does not approve pregame or live prediction, and does not make `research_approval` approved. Game-clock seconds stay elapsed time. Injury reports are usable for a prediction only when `report_time` precedes it. Betting lines without an availability timestamp stay retrospective comparisons. Post-game statistics are not pregame information.

**Players layout correction.** The publisher stores `players` as a table inside `nba.duckdb`, not as a season Parquet file. The raw layer keeps that DuckDB file byte-for-byte and a typed export at `catalog/players/data.parquet`. That export is not a publisher Parquet object. Derived views `player_season_stats_per_game`, `_per_36`, and `_per_100` are still not copied as separate files.

Authoritative local sources, read on 2026-12-12:

- `docs/data_sources/nba_polymarket_overlap_audit.md` — row counts, date overlap, game matching, timestamp classes.
- `docs/data_sources/nba_licensing_audit.md` — provider terms, dataset inventory, look-ahead.
- `tradelab-ai/docs/polymarket_nba_lake.md` and `tradelab-ai/db/migrations/001_raw_polymarket_nba.sql`, `003_lake_manifests.sql` — bucket, prefixes, manifest tables, identifier and timestamp conventions already in production for Polymarket.
- Public data dictionary of [llimllib/nba_data](https://github.com/llimllib/nba_data/blob/main/docs/DATA_DICTIONARY.md), read as documentation. Parquet files were not downloaded. Where that dictionary uses an ellipsis for counting stats, this contract leaves the omitted names unregistered until a future ingest reads the Parquet footer.

The database this contract extends is the local TradeLab PostgreSQL database `tradelab` on `127.0.0.1:55432` (Compose service, schemas `raw` and `ingest`). It is not a Supabase project. The proposed SQL does not enable row-level security and does not grant `anon` or `authenticated`. If these tables are later placed on Supabase, enable RLS and explicit grants before any Data API exposure.

Proposed artifacts, not applied:

- `docs/data_sources/proposed/004_nba_catalog_metadata.sql`
- `docs/data_sources/proposed/nba_dataset_catalog.schema.json`
- `docs/data_sources/proposed/nba_dataset_catalog.json`

`tradelab-ai/db/migrate.py` applies only `tradelab-ai/db/migrations/*.sql`. These files sit outside that directory so a migration run does not execute them.

## Enforcement boundary

Future agents may propose features, joins, and research strategies. Deterministic pipelines are the enforcement point. A pipeline must refuse to build a research feature when any of the following is true:

- The dataset’s `license_classification` is anything other than `approved`.
- The latest row in `raw.dataset_research_approvals` for that revision is missing or has `decision = 'blocked'`.
- A required validation check is missing, failed, or lacks a documented exception.
- The feature’s rows fail the dataset’s temporal predicate in `raw.dataset_temporal_rules` (injury `report_time` before the prediction timestamp, prior game logs only, closing lines without an availability clock, game-clock seconds joined to Polymarket UTC).
- The Parquet bytes, `source_revision`, or transform revision differ from the manifest the feature records.

An agent prompt, a notebook, or a DuckDB session does not override those gates. `query.catalog.connect()` today exposes Polymarket `prices`, `trades`, `events`, and `markets` only. NBA views are added there only after a revision exists and the research gate allows it.

## What already exists

| Piece | Name | Role for NBA |
| --- | --- | --- |
| Bucket | `gs://tradelab-data-lake` | Project `tradelab-storage`, region `us-west1`, class `STANDARD`, uniform bucket-level access, public access prevention. Override with `TRADELAB_GCS_BUCKET`. |
| Raw prefix reserved for NBA | `gs://tradelab-data-lake/raw/nba/` | Named in `tradelab-ai/docs/polymarket_nba_lake.md`. Empty of NBA objects as of this contract. Do not create placeholder objects. |
| Curated prefix reserved for NBA | `gs://tradelab-data-lake/curated/nba/` | Same document. Derived standardized Parquet goes here after a raw revision exists. |
| Polymarket revision (do not move) | `gs://tradelab-data-lake/raw/polymarket/nba/revision=a093af1820a6050f6d9c02f0282b56ca52b9acad/` | Prices and trades. Events and markets remain in PostgreSQL. |
| Manifest tables | `raw.lake_datasets`, `raw.lake_files` | One row per logical dataset revision and one row per Parquet file. NBA reuses these tables. This contract does not alter them. |
| Import bookkeeping | `raw.dataset_imports`, `raw.dataset_import_files` | Hugging Face import resume state. A later NBA import may insert rows. It must not rewrite Polymarket rows. |
| Relational Polymarket | `raw.polymarket_nba_events`, `raw.polymarket_nba_markets` | Crosswalk foreign key target for `event_id`. |
| Query layer | DuckDB in-memory, `ATTACH ... AS pg (TYPE postgres, READ_ONLY)`, GCS bearer secret | Same pattern as `tradelab-ai/query/catalog.py`. Fact scans stay in DuckDB. |
| Local cache root | `~/.tradelab/lake` or `TRADELAB_LAKE_ROOT` | Outside iCloud. This contract does not create a local NBA cache. |

`raw.lake_datasets.dataset_name` is global across sources. Polymarket rows are `polymarket_nba_prices` and `polymarket_nba_trades`. NBA catalog identities therefore use an `nba_` prefix (`nba_games`, `nba_injury_report`). The upstream folder name stays unprefixed (`games`, `injury_report`) because the `raw/nba/` prefix already scopes the path.

Surrogate keys on the new tables use `bigserial`, matching `raw.lake_datasets.dataset_id`. NBA `game_id`, `team_id`, `player_id`, jersey numbers, and sportsbook `provider_id` stay `text`.

---

## 1. Parquet directory structure (GCS)

Two lake layers. A third upstream folder is named “raw” and is a different thing: gzipped HTTP responses on `basketball-data.billmill.org` under `nba/raw/<source>/`. Those payloads are not this contract’s Parquet datasets. A later decision can register them as their own dataset identities. They are not unpacked into the Parquet raw layer.

### Raw layer

Byte-preserving copy of each source-published Parquet file, including its schema, nulls, and values. TradeLab does not rename, retype, or fill columns in this layer. The upstream publisher already writes snake_case names and `VARCHAR` identifiers when it builds those files. That publisher schema is the raw schema.

```text
gs://tradelab-data-lake/raw/nba/revision=<source_revision>/<source_key>/<source_dataset>/season=<end_year>/data.parquet
```

| Token | Value |
| --- | --- |
| `source_revision` | Lowercase hex SHA-256 of the `metadata.json` bytes for that snapshot, or a longer canonical hash defined in section 8 once file bytes are copied. A new upstream upload creates a new `revision=` directory. Objects in an existing revision are immutable. |
| `source_key` | Upstream directory: `stats`, `espn`, `bbref`, `ctg`, `dunksandthrees`, `openrapm`. |
| `source_dataset` | Upstream dataset name: `games`, `schedule`, `team_game_logs`, and the rest of the inventory in section 6. |
| `season=<end_year>` | Hive partition. `2026` is the 2025-26 season. One Parquet file per dataset per season, named `data.parquet`, matching the publisher. |
| Compression | ZSTD, as published and as the Polymarket lake already uses. |

`nba_players` is a catalog table upstream, one row per `player_id`, with no season file. Its raw object is a single file:

```text
gs://tradelab-data-lake/raw/nba/revision=<source_revision>/stats/players/data.parquet
```

Do not invent a season partition for it.

Derived views `player_season_stats_per_game`, `_per_36`, and `_per_100` read the `player_season_stats` files. They do not get a second copy of those bytes. Their catalog identity records `storage_dataset = nba_player_season_stats` and `layer = derived_view`.

Physical rules:

- Partition files by season. Add a further time partition only when a single season file is the wrong grain for the query pattern and the column is a real date the source stores (`as_of_date` on a daily panel). The publisher currently stores daily panels as one file for end-year `2027`. Keep that one-file layout until a measured file size or query plan shows a season file is too coarse. Do not create one file per game. Do not combine seasons into one file.
- Polymarket prices use `source_season=<label>/month=<YYYY-MM>/` because each row has `timestamp_utc`. NBA game facts do not. Do not add a month partition to NBA game files.
- DuckDB must read these paths with `hive_partitioning = true` and `hive_types = {'season': 'INTEGER'}`. Hive inference otherwise types `season` as `BIGINT` and replaces the file’s `INTEGER` column. Session timezone is `UTC`, matching the overlap audit and `query.catalog.connect()`.

`raw.lake_files.source_season` is text and, for Polymarket, already holds labels such as `2024-25`. NBA rows in that existing column use the same label encoding, produced only when `season_end_year` is present:

```text
season_label = (season_end_year - 1) || '-' || lpad(season_end_year % 100, 2, '0')
```

Example: path `season=2026`, `source_season = '2025-26'`, `season_end_year = 2026`. The path keeps the publisher’s end year. The manifest column keeps the Polymarket label. `raw.nba_file_partitions` stores the integer because `raw.lake_files` has no integer season column and this contract does not alter `raw.lake_files`.

### Curated layer

```text
gs://tradelab-data-lake/curated/nba/revision=<curated_revision>/<dataset_name>/season=<end_year>/part-000.parquet
```

`curated_revision` identifies the transform definition plus the raw `source_revision`. `part-000.parquet` follows the TradeLab derived-file name. A season that needs more than one part uses `part-001.parquet` and so on, still inside the season directory, still many games per file.

Every curated file contains every raw column under its raw name. Canonical columns are added when the canonical name, type, or meaning differs. When raw name, type, and meaning already match the canonical field, the raw column is the canonical column and the mapping record says `transform = identity`. Missing and ambiguous values stay null. The curated layer does not invent timestamps, statuses, identifiers, or statistics.

College data under the publisher’s `ncaam/` tree is out of scope. It is not given a TradeLab prefix by this contract.

---

## 2. PostgreSQL metadata tables (proposed, not applied)

Facts stay in Parquet. PostgreSQL holds definitions, file manifests, column semantics, temporal rules, validation, identity maps, and the game crosswalk. There is one table per logical entity for all seasons. Season is a column and a Parquet partition. The proposed SQL does not create a child table per season. It targets PostgreSQL 15 or newer (`UNIQUE NULLS NOT DISTINCT`); the Compose image is `postgres:18`.

Existing tables reused as-is:

| Table | NBA use |
| --- | --- |
| `raw.lake_datasets` | One row per (`dataset_name`, `source_revision`). `relative_path` is the `gs://` revision prefix. `schema_json` is the Parquet footer schema captured at registration. `status` remains the storage status this table already uses for Polymarket (`validated` means checksums and row counts matched). Research approval is a different table so a checksum pass cannot be read as permission to model. |
| `raw.lake_files` | One row per Parquet object: `relative_path`, `sha256`, `byte_size`, `row_count`, `source_season` (label), timestamp range when the file has a real `timestamptz` column. |
| `raw.dataset_imports`, `raw.dataset_import_files` | Optional bookkeeping for a later download. Unique key remains (`source_name`, `revision`). |

Proposed tables in `docs/data_sources/proposed/004_nba_catalog_metadata.sql`:

| Table | Purpose | Key columns |
| --- | --- | --- |
| `raw.dataset_definitions` | Stable catalog identity, grain, license, layer. Exists before any file is copied. | `dataset_definition_id`, `dataset_name` unique, `source_dataset`, `source_key`, `grain`, `primary_key_columns text[]`, `license_classification` |
| `raw.dataset_columns` | Column the agent must read before using a field. | `(dataset_definition_id, column_name)`, `sql_type`, `temporal_class`, `unit`, `nullable`, `definition` |
| `raw.dataset_column_mappings` | Source column to canonical column, with the transform name. | `(dataset_definition_id, source_column, canonical_column)`, `transform` |
| `raw.dataset_temporal_rules` | Allowed research use and the predicate the pipeline enforces. | `(dataset_definition_id, use_name)`, `allowed`, `predicate_sql`, `lag_rule` |
| `raw.nba_file_partitions` | End-year integer for a `raw.lake_files` row. | `file_id` unique FK, `season_end_year`, `season_label` |
| `raw.validation_check_definitions` | The gate catalog. | `check_name` PK, `required` |
| `raw.dataset_validation_runs` | One execution against one revision. | `(dataset_definition_id, source_revision, curated_revision)`, `overall_result` |
| `raw.dataset_validation_checks` | Pass, fail, or pass-with-exception per gate. | `(validation_run_id, check_name)`, `result`, `observed`, `expected` |
| `raw.dataset_validation_exceptions` | Named, reviewed gaps. A check cannot pass with an exception unless this row exists. | `(dataset_definition_id, check_name, exception_key)` |
| `raw.dataset_research_approvals` | The only place `decision = 'approved'` can appear. A trigger rejects approval unless the license is `approved` and every required check passed or has an exception. | `validation_run_id`, `decision` |
| `raw.nba_identity_map` | Abbreviation and foreign-id aliases. Names are not keys. | `(entity_kind, source_name, source_id, season_end_year)`, `resolution`, `nba_abbrev`, `nba_entity_id` |
| `raw.nba_game_crosswalk` | NBA schedule game to Polymarket event. | See section 7. |
| `raw.polymarket_observation_windows` | Price, trade, and game-date bounds of a Polymarket snapshot, quoted from a named audit. | `window_id`, `source_revision` |

`raw.dataset_research_status` is a view: latest approval decision, or `blocked` when no approval row exists.

Large joins of `game_events` (19,235,190 footer rows in the overlap audit) or Polymarket prices (82,904,046 manifest rows) run in DuckDB over Parquet. The crosswalk and catalog are attached read-only from PostgreSQL. Those fact tables are not created in PostgreSQL. The Postgres partitioning guidance for 100-million-row tables applies to tables that live in Postgres; these facts do not.

Experiment metadata is part of the platform role for PostgreSQL and has no table in the current migrations. This contract requires any later experiment row to store `dataset_name`, `source_revision`, `curated_revision`, and `validation_run_id`. It does not create an experiment table.

---

## 3. Canonical field naming and type conventions

Names are lowercase snake_case. Types below are the SQL / DuckDB types agents should expect. Parquet physical types follow the publisher: `VARCHAR` → `text`, `INTEGER` → `integer`, `BIGINT` → `bigint`, `DOUBLE` → `double precision`, `BOOLEAN` → `boolean`, `DATE` → `date`, `TIMESTAMPTZ` → `timestamptz`.

Do not cast `game_id`, `team_id`, `player_id`, `person_id`, `provider_id`, or jersey `num` to a numeric type. Do not strip or insert leading zeros. A value that arrives as `1629027.0` fails validation. Jersey `00` stays the two-character string.

| Canonical field | Type | Meaning |
| --- | --- | --- |
| `game_id` | `text` | NBA game id, 10 digits, zero-padded. Prefix: `001` preseason, `002` regular season, `003` All-Star, `004` playoffs, `005` play-in, `006` NBA Cup final. Playoff and play-in bracket digits are already decoded into `games` columns; other datasets join `games` on `game_id`. |
| `team_id` | `text` | Franchise id as the NBA defines it (`1610612737`). It survives nickname changes. It is not an abbreviation. |
| `player_id` | `text` | NBA person id. Width varies (`2544`, `1629027`). Do not pad to a fixed width. |
| `season_end_year` | `integer` | Publisher column `season`. `2026` means 2025-26. |
| `season_label` | `text` | `2025-26`, derived by the formula in section 1 only from a present `season_end_year`. Matches `raw.polymarket_nba_markets.season` and Polymarket `source_season`. |
| `game_type` | `text` | On `games` and `schedule`: `preseason`, `regular_season`, `all_star`, `playoffs`, `play_in`, `cup_final`. |
| `season_type` | `text` | Vocabulary depends on the dataset. Do not collapse these into `game_type`. Stats `player_season_stats`: `regular_season`, `playoffs`. ESPN `net_pts_season`: `regular_season`, `playoffs`, `play_in`, `cup_final`. Cleaning the Glass: `regular_season`, `playoffs` (playoffs include the play-in). EPM: `regular_season`, `playoffs`. |
| `game_date` | `date` | US Eastern calendar date the NBA lists. It is not a timestamp and has no time of day. A west-coast tip can fall on the next UTC date (`0022400062`: `game_date` 2024-10-22, `start_time` 2024-10-23 02:00:00+00). |
| `scheduled_start_utc` | `timestamptz` | `schedule.start_time`. Scheduled tip. The opening-night sample `0022400061` is 2024-10-22 23:30:00+00, which is 7:30 PM US Eastern. |
| `game_clock_elapsed_seconds` | `double precision` | Seconds from the start of playing time. 720 seconds is one quarter, 2880 is the end of regulation, each overtime is 300. Tenth-of-a-second resolution. Null when the game has no clock. |
| `period` | `integer` | 1–4, then 5 for the first overtime, and so on. |
| `published_at_utc` | `timestamptz` | A source clock that means publication or availability of the record. |
| `collected_at_utc` | `timestamptz` | When the pipeline fetched the record. |
| `ingested_at_utc` | `timestamptz` | TradeLab registration time on `raw.lake_datasets.imported_at` and `raw.lake_files.created_at`. Dataset-level. Do not copy it onto historical fact rows as if the source observed them then. |
| `source_revision` | `text` | Immutable snapshot id. Directory name and `raw.lake_datasets.source_revision`. |
| `provider_id` | `text` | Sportsbook or archive key: `sbr`, `odds_api_consensus`, `100` (DraftKings), `58` (ESPN BET). Stored as text because `sbr` and `odds_api_consensus` are not integers. |

Controlled vocabularies that share a column name and must stay separate:

| Dataset | Column | Values |
| --- | --- | --- |
| `injury_report` | `status` | `Out`, `Doubtful`, `Questionable`, `Probable`, `Available` |
| `player_game_status` | `status` | `played`, `dnp`, `dnd`, `nwt`, `inactive` |
| `espn_injuries` | `status` | `out`, `day_to_day`, `suspension` |
| `schedule` | `status` | `scheduled`, `in_progress`, `final` |

A single canonical availability enum is not defined. `Out` and `inactive` are different facts from different times. Unmapped comparisons stay null.

Statistical names keep the publisher’s snake_case (`fgm`, `fga`, `fg3m`, `oreb`, `dreb`, `reb`, `ast`, `stl`, `blk`, `tov`, `pts`, `plus_minus`). Units:

| Family | Unit | Where stated |
| --- | --- | --- |
| Counting stats (`fgm`, `pts`, …) | counts, `integer` | Dictionary |
| `player_game_logs.min`, `team_game_logs.min` | minutes played, box-score total, `double precision` | Overlap audit sample (29.9, 30.3, 26.63) and the dictionary’s minutes checks on rotations |
| `player_box.seconds_played` | seconds on the floor, `integer` | Dictionary: ESPN `mm:ss` truncates; `seconds_played` is exact when present. This is a duration, not `game_clock_elapsed_seconds`. |
| `game_events.x`, `game_events.y` | tenths of a foot from the basket (`xLegacy`, `yLegacy`) | Dictionary |
| `game_events.shot_distance` | feet | Dictionary |
| OpenRAPM `o_rating`, `d_rating`, `rating`; EPM; CTG `off_rtg`, `def_rtg` | points per 100 possessions | Dictionary |
| EPM percentage columns (`usg_pct`, `ts_pct`, …) | fractions (`0.561`) | Dictionary |
| Basketball-Reference `tov_pct` and rebound rates | percentage-point scale (`11.2`), not a fraction | Dictionary |
| NBA advanced `off_rating`, `usg_pct`, `pie` on game logs | publisher advanced box score, unscaled | The dictionary names the columns and does not state fraction versus percent for each one. Do not rescale. Register the unit as `nba_advanced_box_score` until a footer sample states it. |
| Spreads and totals | points, `double precision`, home-team spread (negative means the home team is favored) | Dictionary |
| Moneylines and side prices | American odds, `integer` (`-324`, `261`) | Dictionary |

Home team covers when `margin + spread > 0`, using the home team’s `plus_minus` from `team_game_logs`. That definition is documentation for a later feature. The raw and curated line columns stay the published open and close numbers.

Provenance columns that are constant for a revision live on `raw.lake_datasets` and `raw.lake_files` (`source_name`, `source_url`, `source_revision`, `license`, `schema_json`, `sha256`). They are not repeated on every Parquet row, matching the Polymarket lake rule.

---

## 4. Source-to-canonical mapping rules

1. Copy the published Parquet into the raw prefix unchanged.
2. Register the footer schema into `raw.lake_datasets.schema_json` and `raw.dataset_columns` at registration time. Columns the dictionary writes as `min, fgm, fga, ..., pts` are not invented here. `column_inventory = dictionary_partial` on those datasets until the footer is read.
3. In curated data, keep every source column. Add a canonical column only when the name or meaning in section 3 differs.
4. Record each pair in `raw.dataset_column_mappings` with `transform` of `identity`, `rename`, `season_label`, or `unmapped`.
5. Leave nulls null. A player absent from `injury_report` is not recorded as healthy. A team printed `NOT YET SUBMITTED` has no rows. A missing `player_game_status` row before 2026-11-05 is not evidence the player was inactive.
6. Keep a source-specific metric when the publisher’s calculation differs from a similarly named metric elsewhere. Do not overwrite it with a “standard” formula.

Mappings that are specified now:

| Canonical | Source | Transform |
| --- | --- | --- |
| `game_id`, `team_id`, `player_id` | same names, `VARCHAR` | `identity` |
| `season_end_year` | `season` `INTEGER` | `rename` |
| `season_label` | `season` | `season_label` formula, only when `season` is non-null |
| `scheduled_start_utc` | `schedule.start_time` | `rename`. `games` has no tip column. Do not fill one from `game_date`. |
| `game_date` | `game_date` `DATE` | `identity` |
| `game_clock_elapsed_seconds` | `game_events.time`, `game_rotations.in_time`, `game_rotations.out_time` | `rename`. Source columns remain. |
| `published_at_utc` | `injury_report.report_time` | `rename`. Header time, US Eastern, stored by the publisher as `timestamptz`. |
| `collected_at_utc` | `espn_injuries.fetched_at` | `rename` |
| `published_at_utc` on ESPN injuries | `espn_injuries.updated_at` | `rename`. This is ESPN’s edit time. Availability in this catalog is `fetched_at`, which can be later (`updated_at` 2026-10-19 on a row fetched 2026-11-12). |
| `designated_home_team_id` | `schedule.home_team_id` | `rename`, and only on a schedule-sourced field. `games.home_team_id` stays null at neutral sites. Do not backfill `games` from `schedule`. |
| `player_id` on `bbref_salaries` | `player_id` when present | `identity`. `bbref_id` stays a source key (`tatumja01`) and is mapped in `raw.nba_identity_map` when a later ingest loads `player_ids.csv`. A null `player_id` stays null. |

`game_events.person_id` is the publisher’s actor id: usually a player, sometimes a coach (technical, ejection), sometimes an unexplained replay id, null on team actions. Curated data keeps `person_id`. It does not copy `person_id` into `player_id`. A reliable coach-versus-player discriminator is unresolved (section 11).

Source-specific metrics to preserve:

| Column | Why it stays as published |
| --- | --- |
| `team_game_logs.plus_minus` | Computed by the publisher as the margin. The NBA feed value is wrong on 9 preseason games and is not in the published file. |
| `team_game_logs.poss`, `player_game_logs.poss` | Counted from `game_events`, not from `fga + 0.44 * fta + tov - oreb`. |
| `team_game_logs.team_oreb` | Team offensive rebounds from play-by-play. Null when the game has no clock. Distinct from `oreb`. |
| `player_box` / `team_box` net points, usage, win probability | ESPN definitions. Counting stats may share names with NBA logs and still differ. Keep both datasets. |
| `bbref_*` opponent and shooting columns | Basketball-Reference definitions. Rebound and turnover totals differ from NBA logs. Percentage columns use the 11.2 scale. |
| `ctg_team_summary.*` | Garbage-time-free. `spread_diff` is null before 2012. |
| `openrapm` decomposition (`o_box_score`, `o_on_court`, …) | Null when the decomposition file is missing or is a different version. `wosa` null rules change on 2026-11-03 and 2026-12-03. |
| `betting_lines.close_*` | “Close” means the publisher’s close: Odds API median of the last pre-tip snapshot (time not stored), ESPN’s close or last line fetched after the game is final, or the Sportsbook Review archive after the publisher’s swap repair. Those three are not one definition. `provider_id` keeps them apart. |

`player_season_stats_per_game`, `_per_36`, and `_per_100` are SQL projections: counting stats divided by `gp`, by `min / 36`, or by `poss / 100`. Rates, `gp`, and `poss` are not scaled. A zero denominator is null. They are catalogued as derived views, not as extra measurements.

---

## 5. Timestamp semantics

Every time-bearing column is classified as one of:

| Class | Definition | UTC column allowed |
| --- | --- | --- |
| `actual_event_time` | The instant the action happened, with a defensible zone. | Yes, when the source provides that instant. |
| `publication_time` | When the publisher released the fact. | Yes, when the source provides a clock. A date-only publication stays `date`. |
| `scheduled_time` | The announced tip. | Yes. `schedule.start_time` is this class. |
| `game_clock_elapsed` | Seconds of playing time from the start of the game. | No. Do not store it as `timestamptz`. Do not add it to `scheduled_start_utc`. |
| `calendar_date` | A civil date with no time of day. | No. Do not invent midnight UTC. |
| `collection_time` | When this pipeline fetched the payload. | Yes, when a clock was stored. |
| `ingested_time` | When TradeLab registered the revision. | Yes, on the manifest row only. |
| `retrospective` | A value computed after the games it describes, including a full-season refit stamped with a later build date. | Only the build or as-of value the source stored. The statistics themselves are not an event time. |

No column in this catalog is classed `actual_event_time`. The overlap audit’s sample game `0022400061` has scheduled tip 7:30 PM Eastern and a period-end description that reads about 7:36 PM to 9:40 PM, with the description labeled EST on an EDT night. That clock is inside `description` on period start and end rows. It is not a structured column. Do not parse `description` into `timestamptz` in this curated layer.

`game_events.time = 2880` on that game is the end of regulation playing time. The description’s wall clock is about two hours after tip. Stoppages, halftime, and reviews are outside the game clock. Adding `time` to `start_time` is forbidden. The same rule covers `in_time` and `out_time`.

`player_game_logs.min` and `player_box.seconds_played` are box-score durations. `team_box.n_times_pts_allowed_off_live_tov` is a count. None of them is a timestamp.

Column classification, from the overlap audit and the dictionary:

| Column | Class |
| --- | --- |
| `schedule.start_time` | `scheduled_time` |
| `schedule.game_date`, `games.game_date`, `team_game_logs.game_date`, `player_game_logs.game_date`, `injury_report.game_date` | `calendar_date` |
| `game_events.time`, `game_rotations.in_time`, `game_rotations.out_time` | `game_clock_elapsed` |
| `injury_report.report_time` | `publication_time` |
| `espn_injuries.fetched_at` | `collection_time` |
| `espn_injuries.updated_at` | `publication_time` of the ESPN entry; availability is `fetched_at` |
| `espn_injuries.as_of_date`, `espn_injuries.return_date` | `calendar_date` (`return_date` is an expectation) |
| `rosters_daily.as_of_date` | `calendar_date` of the fetch, US Eastern, no time of day |
| `epm_daily.as_of_date`, `epm_predictive.as_of_date`, `epm_predictive_daily.as_of_date`, `team_epm.as_of_date`, `team_epm_daily.as_of_date` | `calendar_date` of the fetch or the prediction file |
| `ctg_team_summary.as_of_date` | `retrospective` for finished seasons (one scrape date restates the season). For the current season it is the fetch date of a single snapshot, not a stored daily panel. |
| `openrapm.built` | `retrospective` publication date. Every season in the overlap audit, 1997 through 2027, shares `built = 2026-12-11`. |
| `team_openrapm.through_date`, `team_openrapm_daily.through_date` | `calendar_date` of the last games included |
| `team_openrapm.built`, `team_openrapm_daily.built` | `publication_time` as a date, not a clock |
| `betting_lines` open and close columns | No time column. Class the numbers as measurements whose availability time is unknown. |
| `player_game_status` | No time column. The row is `retrospective`. |
| `raw.lake_datasets.imported_at` | `ingested_time` |

Polymarket clocks, already in the lake, for the join this crosswalk enables:

| Column | Class |
| --- | --- |
| `raw.polymarket_nba_markets.game_start_time_utc` | `scheduled_time` as Polymarket published it. Original text stays in `game_start_time`. |
| `raw.polymarket_nba_events.start_date_utc` | Event-record start. The overlap audit shows it is not tipoff (`nba-nyk-bos-2024-10-22` starts 2024-10-21 20:21:11+00). |
| Price and trade `timestamp_utc` | Observation time of the market print, `timestamp[ns, UTC]` in Parquet. |

Do not infer an actual tip from `scheduled_start_utc`. The sampled game started about six minutes later, and that difference is not a column.

---

## 6. Dataset-specific temporal restrictions

Polymarket snapshot this contract joins against, from the overlap audit (manifest bounds, Parquet not re-scanned): revision `a093af1820a6050f6d9c02f0282b56ca52b9acad`, price timestamps 2023-12-18 19:00:03+00 through 2026-10-08 12:59:24+00, trade timestamps 2023-12-18 19:33:59+00 through 2026-10-08 13:07:44+00. Game-date overlap in that audit uses the inclusive civil dates 2023-12-18 through 2026-10-08.

Uses:

| Use | Pipeline may emit a feature only when |
| --- | --- |
| `pregame_prediction` | Every input row was available before `prediction_timestamp`, and the license and validation gates pass. |
| `live_prediction` | The input has an actual event time or a market observation time that orders it against the prediction. Game-clock seconds do not qualify. |
| `postgame_analysis` | The question is about a completed game and the columns are results or post-game labels. |
| `historical_performance` | The feature game’s `game_date` is strictly earlier than the predicted game’s `game_date`. |
| `sportsbook_comparison` | The comparison is labeled with the line’s availability class. A line with no availability timestamp is a post-hoc comparison. |

Required lag for box scores and play-by-play used as priors: `feature.game_date < predicted.game_date`. `game_date` is an Eastern date. The tables do not store a final-whistle time. A same-date earlier tip is not treated as known at a later tip the same day, because that would invent an availability instant. `schedule.status = 'final'` inside the overlap window describes the November 2026 (and later) snapshot of seasons 1997–2026, not the status traders saw on the game date.

Licensing for every dataset below is `restricted` or `unknown` as of the licensing audit. `research_approval` stays `blocked` regardless of how well a temporal predicate fits. The predicates are the rules a later approved ingest must enforce.

### Spine and lookups

| Dataset | Grain | Seasons (end year) | Time columns | Uses that survive a later license |
| --- | --- | --- | --- | --- |
| `games` | Game in `team_game_logs` | 1997–2027, 40,453 rows | `game_date` calendar | Historical identity. No tip clock. Neutral-site home and away are null. |
| `schedule` | Game on `scheduleleaguev2`, played or not | 1997–2027, 41,448 rows | `game_date` calendar, `start_time` scheduled | Pregame spine for id, date, scheduled tip, teams, `game_type`, `neutral_site`. `status` and `status_text` stay out of pregame features. Seasons 1997–2026 were fetched once in November 2026. |
| `team_seasons` | Team-season, including All-Star and international opponents | 1997–2027, 1,069 rows | none | Join for `nba_abbrev`, `full_name`, `is_nba`. Abbreviation is not unique inside a season (`MEL`). |
| `player_seasons` | Player-season | 1997–2027, 17,977 rows | none | `played` is false for rostered players with no games. Finished seasons reflect the final roster. |
| `players` | One row per `player_id` | first season min 1997, last season max 2027, 4,483 rows | none | Latest name only. Not a key. |

`games` inside the price-window dates: 3,758, of which 3,583 are neither preseason nor all-star. Season 2027 inside the window is 23 preseason games (2026-10-03 through 2026-10-08). The 2026-27 regular season starts 2026-10-20, after the tape.

### Results known after the game

| Dataset | Grain | Key | Restriction |
| --- | --- | --- | --- |
| `team_game_logs` | Team-game, traditional and advanced box | publisher key includes `game_id` and `team_id` (full key confirmed at footer registration) | Final `pts`, `win`, `plus_minus`. Historical use requires `game_date` strictly before the predicted game. Same-game box score is a post-game fact. 80,906 rows, dates 1996-11-01 through 2026-12-11. |
| `player_game_logs` | Player-game, players who played | `game_id`, `player_id` | DNPs are absent. Same lag as team logs. 849,249 rows. |
| `player_box`, `team_box`, `four_factors`, `player_details` | ESPN game-level | `game_id` plus team, player, and `action_type` as the dictionary states | End-of-game net points and win probability. No preseason rows in the 2024–2027 `player_box` join. 2026 regular season is 1,228 games versus 1,230 in `games`; the two missing ids were not identified. `four_factors`, `team_box`, and `player_details` were not separately distinct-counted. |
| `player_game_status` | Player-game availability after the fact | `(game_id, player_id)` | `starter`, `played`, `status`, `reason`, `comment` are retrospective. Allowed as a label and as history under the prior-game lag. Forbidden as a same-game pregame feature. Inactives from `rosters_daily` exist from 2026-11-05. Earlier absence is not an inactive flag. |
| `game_events` | Play-by-play action | `(game_id, action_id)` | `time` is game clock. Running `home_score` / `away_score` include the eventual result if the last rows are used at tip. Prior completed games are historical. Live join to Polymarket `timestamp_utc` is forbidden. Every `games` row with `game_date` in the price window has events. 19,235,190 rows. |
| `game_rotations` | Player stint | `(game_id, player_id, in_time)` | `in_time` / `out_time` are game clock. `matches_box_score` is a post-game reconciliation flag, constant for the game. Same live-join prohibition. 2,382,054 rows. 2025 All-Star target-score games have no rows. |

### Season aggregates

These rows describe a season or a refit. They have no per-game availability time. Using a 2024 row on a date inside 2023-24 leaks later games. They are post-game descriptions of a finished season once the season is over, and they are not pregame features for games inside that season.

| Dataset | Grain | As-of |
| --- | --- | --- |
| `player_season_stats` and the three per-mode views | Player-season-type totals | None. Current season is a running total. 21,160 rows each (same files). |
| `net_pts_season` | Player-season-type, ESPN | None. Finished seasons hold the last run (2019–2025 fetched October 2026). 2026 day files can disagree with later totals. |
| `bbref_team_stats` | Team regular season | None. 540 rows, end years 2010–2027. |
| `bbref_salaries` | Player-team-season dollars. Key is `season`, `team_id`, `bbref_id`. NBA `player_id` is null when the player is absent from that season's `player_seasons`. | No publication date. Buyouts and two-way nulls can be end-of-season facts. Salary is integer dollars. 10,415 rows. |
| `ctg_team_summary` | Team-season-type | `as_of_date` 2026-10-10 for seasons through 2026, including 2024–2026, and 2026-12-12 for season 2027. After the price window. `*_last_2wk` on a finished season is the last two weeks of that season. |
| `epm` | Player-season-type actual EPM | No as-of column. Seasons 2026–2027 only. The 2026 file is an end snapshot of 2025-26. |
| `epm_predictive` | One prediction per player | Two dates: 2026-06-13 (season 2026, 596 rows) and 2026-12-12 (season 2027, 541 rows). The June date is the last day of the 2026 playoffs, not a pre-tip history. |
| `openrapm` | Player-season rating | `built` 2026-12-11 on all 14,361 rows, seasons 1997–2027. |

### Point-in-time feeds

| Dataset | Predicate | Window overlap |
| --- | --- | --- |
| `injury_report` | `report_time < prediction_timestamp`. For a feature of that game’s tip, also `report_time < schedule.start_time`. Key `(report_time, game_id, player_id)`. | 3,580 distinct `game_id`s with `game_date` 2023-12-18 through 2026-06-13. Three fewer than the 3,583 non-preseason, non-all-star games; the ids were not identified. No rows for 2026-10-03 through 2026-10-08. Past days keep the last report before each tip, not every 15-minute PDF. 371,673 rows, end years 2019–2027. |
| `espn_injuries` | Availability is `fetched_at < prediction_timestamp`. `updated_at` may be earlier and is not the catalog’s availability time. `return_date` is an expectation. | First fetch 2026-11-12 18:43:22+00. No overlap with the price tape. 42,471 rows. |
| `rosters_daily` | `as_of_date` is the fetch date. Use the latest snapshot on or before a decision date only when that date is on or after 2026-11-05 and the license allows it. | No overlap. 19,951 rows, end year 2027. |
| `epm_daily` | `as_of_date` is the US Eastern fetch morning and includes the previous night. | First date 2026-10-31. No overlap. |
| `epm_predictive_daily` | Same, prediction file. | First saved page 2026-10-20. No overlap with a tape that ends 2026-10-08. |
| `team_epm`, `team_epm_daily` | Predictive rotation ratings. Daily file from 2026-11-12. | No overlap. |
| `team_openrapm`, `team_openrapm_daily` | `through_date` is the last games counted. `built` is the file’s publication date, usually the next day. | Daily `through_date` from 2026-11-08. No overlap. |

### Sportsbook lines

`betting_lines` is one row per game and `provider_id`. Preseason and All-Star games are absent. Live odds are absent. There is no odds timestamp.

| `provider_id` | Seasons | What the number is | Inside the price-window join |
| --- | --- | --- | --- |
| `odds_api_consensus` | 2020 bubble through 2026 | Median close spread and close total of 9–19 books at the last snapshot before tip. The snapshot time is not a column. Opens and moneylines are null in the window. | 3,583 games, 2023-12-18 through 2026-06-13. Open spread is entirely null. |
| `100` DraftKings | 2026 on | ESPN site API, fetched after the game is final. Open and close spread, total, moneylines, and prices. Where the book has no separate close, close is the last line. | 1,071 games, 2025-11-24 through 2026-06-13. |
| `58` ESPN BET | until 2025-11-30 | Same ESPN fetch. | 299 games, 2025-10-21 through 2025-11-30. |
| `sbr` | 2012–2022 | Sportsbook Review archive, open and close spread and total, closing moneylines, after the publisher repaired swapped close spread and total on about 7% of games. | No rows inside the window. |

`sportsbook_comparison` may describe these numbers only with the availability gap stated beside them. `pregame_prediction` and `live_prediction` are forbidden for `open_*` and `close_*` until a row carries a verified availability timestamp. A methodology sentence in the dictionary (“last snapshot before tip”) is not that timestamp. Season 2027 lines join only to `schedule.status = 'final'` (356 rows in the audit).

---

## 7. Game crosswalk structure

Table: `raw.nba_game_crosswalk`. Grain: one attempted correspondence between one Polymarket event and one NBA `schedule` game, for one named audit. Original identifiers and times from both sides are stored. The match method, the confidence, and the validation result are stored. Ambiguous pairs stay `candidate_unresolved` or `rejected_ambiguous`. The loader does not delete the losing pair to force a unique map.

Polymarket has no NBA `game_id`. The audit matched events and markets onto `schedule` with team codes and dates. Price rows were not used.

### Columns

| Column | Type | Source |
| --- | --- | --- |
| `crosswalk_id` | `bigserial` | Surrogate |
| `audit_id` | `text` | `overlap-2026-12-12` for the current audit |
| `polymarket_event_id` | `text` | `raw.polymarket_nba_events.event_id`. Foreign key. Null only on an NBA-only unmatched row. |
| `polymarket_slug` | `text` | Event slug, unchanged |
| `polymarket_season_label` | `text` | Market `season` (`2024-25`) |
| `polymarket_game_start_time_text` | `text` | Market `game_start_time` original text |
| `polymarket_game_start_time_utc` | `timestamptz` | Market `game_start_time_utc`. Null on the six 2024 play-in moneylines. |
| `nba_game_id` | `text` | `schedule.game_id` |
| `nba_season_end_year` | `integer` | `schedule.season` |
| `nba_game_date` | `date` | `schedule.game_date` |
| `nba_scheduled_start_utc` | `timestamptz` | `schedule.start_time` |
| `nba_home_team_id`, `nba_away_team_id` | `text` | Schedule designations, including neutral sites |
| `nba_game_type` | `text` | `schedule.game_type` |
| `match_method` | `text` | Enum below |
| `start_time_delta_seconds` | `double precision` | Epoch difference of the two timestamptz values when both exist. Null when either is null. A check requires the stored value to equal that difference. |
| `start_time_equal` | `boolean` | True only when both timestamps exist and are equal |
| `inside_price_window` | `boolean` | `nba_game_date` between the audit’s game-date bounds, inclusive |
| `match_status` | `text` | `high_confidence`, `candidate_unresolved`, `rejected_ambiguous`, `unmatched_polymarket`, `unmatched_nba` |
| `validation_result` | `text` | `not_run`, `pass`, `fail` |
| `notes` | `text` | Method detail, postponement, manual cup final |

Partial unique indexes, per `audit_id`:

- `polymarket_event_id` is unique among `high_confidence` rows.
- `nba_game_id` is unique among `high_confidence` rows.

A second high-confidence insert for the same event or the same game fails. Both candidates remain below that status until a person records which pair is unique. `high_confidence` also requires both timestamps, `start_time_equal`, a pair-slug method, and `start_time_delta_seconds = 0`.

`match_method` values, named from the audit’s procedure:

| Method | Audit count | Rule |
| --- | --- | --- |
| `slug_date` | 2,664 | Pair slug, unordered team pair on the slug date, after `PHO`→`PHX` and `WSH`→`WAS` |
| `slug_previous_day` | 93 | Same pair on the previous day |
| `slug_next_day` | 3 | Same pair on the next day |
| `game_start_eastern_date` | 2 | Eastern date of `game_start_time_utc` after the slug-date attempts missed. These are the two `gst_et` postponement matches `nba-dal-mil-2026-01-25` and `nba-den-mem-2026-01-25`. |
| `nickname_moneyline` | part of the 2,797 | Event slug is not a pair-date slug. Outcomes nicknames matched on the Eastern date of `game_start_time_utc`. |
| `play_in_bounded_window` | 6 | 2024 play-in moneylines with null `game_start_time_utc` and `is_game = false`, each nickname pair once between 2024-04-16 and 2024-04-19. |
| `cup_final_manual` | 1 | `0062400001`, MIL at OKC, `game_date` 2024-12-17, `neutral_site` true. A sibling row’s `game_start_time_utc` equals `schedule.start_time` (2024-12-18 01:30+00). The winner market is typed `totals` and `is_game` is false. |

Slug order is away-then-home on 2,761 of 2,762 matched pair-slug events. One matched event is home-then-away; the slug was not isolated. The crosswalk stores team ids from `schedule`, not from slug order.

### Cohort numbers

The overlap audit publishes two different counts that are both 2,733. This contract does not treat them as the same set.

| Cohort | Audit figure | What it counts |
| --- | --- | --- |
| Pair-slug events matched to a schedule game | 2,762 of 2,867 pair slugs | All pair-slug matches, including games after the tape |
| Set A. Pair-slug matches with NBA `game_date` inside 2023-12-18..2026-10-08 | 2,733 events | Plus 29 pair-slug matches dated after 2026-10-08. 2,733 + 29 = 2,762 |
| Set B. Pair-slug matches whose `game_start_time_utc` equals `schedule.start_time` | 2,733 events | Plus 16 that differ by at most one hour and 13 that differ by more. 2,733 + 16 + 13 = 2,762. The sentence is not limited to the price window |
| Distinct NBA games matched inside the price window | 2,804 | Pair slugs, non-pair moneylines, 6 play-in games, and 1 cup final |
| Distinct games from pair slugs plus non-pair moneylines, inside the window, before play-in and cup | 2,797 | 2,797 − 2,733 (set A) = 64 non-pair moneyline games, if each in-window pair-slug event is a distinct game. The audit did not publish that distinct count |
| Franchise schedule games in the window with both teams `is_nba` | 3,740 | 936 have no Polymarket game match |

Set A and set B are different partitions of the same 2,762 pair-slug matches. They have the same size. The audit does not say they contain the same events. The 29 post-window games and the 29 clock disagreements (16 + 13) are different cuts. They must not be collapsed.

**High-confidence cohort.** `match_status = high_confidence` is set B: pair-slug method, both timestamps present, timestamps equal. The expected row count for `audit_id = overlap-2026-12-12` is **2,733**. That is the audit’s exact scheduled-start count. `inside_price_window` is stored on each row and is not assumed true for all 2,733. Validation fails if the high-confidence row count differs from 2,733, if any of those rows has a non-zero delta, or if `count(*)` differs from `count(distinct polymarket_event_id)` or `count(distinct nba_game_id)`. The audit reported set B as events and did not publish a distinct-`game_id` count for it.

**Candidate matches.** Every other correspondence the audit counted is stored as `candidate_unresolved`. That includes the 16 near-hour disagreements, the 13 larger disagreements, the non-pair moneylines, the 6 play-in games (null Polymarket tip, so they cannot satisfy exact-start), and the cup final. The cup final’s clocks are equal and its method is manual, so it stays unresolved until a separate promotion is written. Promoting it would make the high-confidence count 2,734 and fail the set-B check.

**The figure 71.** The audit does not contain 71. Arithmetic on set A is 2,804 − 2,733 = 71, which is 64 + 6 + 1: the in-window matches that are not in-window pair-slug events. That is not “the matches that failed the exact-start test.” Subtracting set B from 2,804 mixes a count that includes post-window games with an in-window game count. The loader must not materialize a 71-row file to satisfy that arithmetic. Validation reconciles the published components (2,762, 2,733, 29, 16, 13, 2,797, 6, 1, 2,804). It does not use 71 as a target.

Unmatched rows the audit described, stored with `unmatched_polymarket` or `unmatched_nba` so they are not silently dropped:

- 852 regular-season games from 2023-12-18 through 2024-04-14 with no per-game Polymarket slug. First unmatched id in the audit: `0022300349`.
- 70 preseason games and 14 spring-2024 playoff games.
- 77 July 2025 summer-league slugs. Real Polymarket listings. No July 2025 dates in `games`.
- All-star exhibition codes `CGS`, `CRS`, `KYS`, `SOG`, `STARS`, `STRIPES`, `WORLD`. Rising Stars schedule rows have null team abbreviations.
- 19 April–June 2026 playoff slugs more than one day from a played game, including series games that were not played (`nba-nyk-sas-2026-06-19`).
- January 2025 postponements whose played date is outside the one-day rule (`nba-cha-lal-2025-01-09` and the siblings named in the audit). The two that did match are the `game_start_eastern_date` rows above.

756 events have `is_game` false (series winners, champions, and awards). 2,917 events have `is_game` true. The false rows stay out of the game crosswalk.

Identity aliases from the same audit, seeded in the proposed SQL as `raw.nba_identity_map` rows with `nba_entity_id` null until a season’s `team_seasons` row is joined: `PHO` → abbreviation `PHX`, `WSH` → `WAS`. The unresolved codes above are seeded with `resolution = unresolved` and a null abbreviation. A duplicated `nba_abbrev` such as `MEL` fails team-id resolution and leaves `nba_entity_id` null.

---

## 8. Validation framework

No import exists, so these checks are not executed. A dataset revision becomes eligible for `raw.dataset_research_approvals.decision = 'approved'` only when every required check is `pass` or `pass_with_exception`, and `license_classification = 'approved'`. The trigger in the proposed SQL rejects any other approval. Current licenses are `restricted` or `unknown`, so approval is impossible until the licensing gate changes by a later, explicit edit.

Results live in `raw.dataset_validation_runs` (one row per definition, source revision, and curated revision) and `raw.dataset_validation_checks` (one row per gate). Exceptions live in `raw.dataset_validation_exceptions` and must name the gap before a check may use `pass_with_exception`. File checksums and row counts also land on the existing `raw.lake_files` columns.

| Check | Pass | Fail |
| --- | --- | --- |
| `source_checksum` | SHA-256 of each object equals `raw.lake_files.sha256`. GCS `crc32c` and byte size match the upload record stored on the run. `source_revision` matches the directory. A second upload of different bytes uses a new revision. | Any mismatch, or an object overwritten in place. |
| `row_count` | Parquet footer `num_rows`, summed across season files, equals `raw.lake_files.row_count` and the publisher `metadata` count captured in `schema_json` / the run’s `expected` payload. | Any difference. The games audit check (footer 40,453 equals `count(*)`) is the pattern. |
| `schema_type` | Footer column names and types match the registered schema. Identifier columns are string types. `season` in DuckDB is `INTEGER` after `hive_types`. Dates are `date`. Clocks that are `timestamptz` in the dictionary are `timestamptz`. | A numeric identifier type, a missing required column, or an extra column not registered as a schema change on a new revision. |
| `primary_key_uniqueness` | `count(*) = count(distinct primary key)` for the key in section 6. | Any duplicate key. |
| `identifier_referential` | `game_id` on played-game facts exists in `games`, except documented schedule-only games. `injury_report.game_id` resolves to `schedule.game_id`, including games that have not been played and are therefore absent from `games`. Season, game date, and team id must match that schedule row when those columns are present. `player_id` exists in `players` or the season’s `player_seasons` where the dictionary requires it. `team_id` on other datasets exists in `team_seasons` for that season. Orphans are counted, not deleted. | An orphan outside `raw.dataset_validation_exceptions`. Known schedule holes already named by the dictionary (`0011600008` absent, `0011300114` and `0011600107` on the schedule and not in `games`) must be exception rows before this check can pass. An injury-report game id in neither `schedule` nor a matching season, date, and team is a failure. Absence from `games` alone is not. |
| `season_date_coverage` | Distinct `season` values run from `first_season` to `last_season` with no missing end year. `season_label` matches the formula. `game_date` min and max are recorded. A missing calendar day is a documented gap, not a silent fill. | A missing season number, a label that disagrees with the end year, or a date range that disagrees with the registered coverage without an exception. |
| `null_missing` | Null rates are computed for required ids and for the time columns in section 5. Required ids are non-null except where the dictionary requires null (neutral-site teams on `games`, unknown Cup teams on `schedule`, clockless `game_events.time`). | A required id is null outside those rules, or a null rate is unrecorded. |
| `value_range_unit` | `game_id` matches `^[0-9]{10}$` as text. Prefix agrees with `game_type` on `games`. `period` is a positive integer. Game-clock seconds are null or between 0 and 2880 plus 300 per overtime period actually present. Spreads and totals are finite. American odds are integers. Status values stay inside the dataset vocabulary in section 3. Percent columns are not rescaled. | A castable-looking id that is not 10 characters, a clock stored as `timestamptz`, a status from the wrong vocabulary, or a unit conversion. |
| `duplicate_fanout` | A many-to-one join (`game_id` to `games`, `player_id` to `players`) does not increase the fact row count. The high-confidence crosswalk is one event to one game. `person_id` joined to `players` is reported as a fan-out risk and is not a required inner join. | Any increase in row count, or two high-confidence rows for one event or one game. |
| `source_curated_reconciliation` | Curated row count equals raw row count at the same grain. Each identity mapping is equal on the non-null keys. Null counts of source columns are unchanged. Canonical columns that are renames equal the source column. | A dropped row, a filled null, or a renamed column that differs. |
| `known_gaps_documented` | Each gap in section 6 and section 11 that affects the revision has an exception row or a catalog note, including the three unidentified `injury_report` games and the unidentified `player_box` games. | A known gap with no record. |
| `licensing` | `license_classification = 'approved'` and the approval note cites the written grant. | `restricted`, `unknown`, `conditional`, or `out_of_scope`. This check fails for every current dataset. |
| `temporal_semantics_registered` | Every time-bearing column has one class in section 5, and every use in section 6 has a `raw.dataset_temporal_rules` row. | A time column with no class, or a use with no predicate. |
| `crosswalk_reconciliation` | High-confidence count is 2,733 for `overlap-2026-12-12`. Component counts match section 7. Play-in rows with null tips are unresolved. No high-confidence row has a null or unequal tip. | A forced unique match, a missing component, or a high-confidence row outside set B. |

`overall_result` is `pass` only when every required check is `pass` or `pass_with_exception`. A single `fail` sets `overall_result` to `fail` and leaves research approval `blocked`.

---

## 9. Machine-readable catalog design

Agents discover a dataset by querying `raw.dataset_definitions`, `raw.dataset_columns`, `raw.dataset_temporal_rules`, and `raw.dataset_research_status`.

```sql
SELECT dataset_name, grain, license_classification, research_approval
FROM raw.dataset_research_status;

SELECT column_name, sql_type, temporal_class, unit, definition
FROM raw.dataset_columns
WHERE dataset_definition_id = (
  SELECT dataset_definition_id FROM raw.dataset_definitions WHERE dataset_name = 'nba_injury_report'
);
```

The view and tables expose:

| Agent question | Where it is answered |
| --- | --- |
| Description and grain | `raw.dataset_definitions.grain`, `description` |
| Columns and types | `raw.dataset_columns` |
| Primary and foreign keys | `primary_key_columns`, `references_dataset`, `references_columns` |
| Source and provenance | `source_key`, `source_dataset`, `source_url`, and the linked `raw.lake_datasets` revision |
| Date and season coverage | `season_end_year_min`, `season_end_year_max`, `coverage_note`, plus `raw.nba_file_partitions` after a revision exists |
| Timestamp semantics | `temporal_class` on each column |
| Units and metric definitions | `unit`, `definition` |
| Missing-data limitations | `missing_data_note`, validation exceptions |
| Temporal usage restrictions | `raw.dataset_temporal_rules` |
| Validation status | latest `raw.dataset_validation_runs.overall_result` |
| Licensing status | `license_classification` and `raw.dataset_research_status.research_approval` |

`docs/data_sources/proposed/nba_dataset_catalog.schema.json` is the JSON Schema for a catalog document. `docs/data_sources/proposed/nba_dataset_catalog.json` is a proposed document that lists every NBA dataset in the publisher inventory with grain, keys, license, temporal class, and the uses from section 6. Column lists there are the columns the dictionary names explicitly. Datasets whose dictionary entry uses an ellipsis are marked `column_inventory: dictionary_partial`. Both files are specifications. They are not loaded into PostgreSQL.

DuckDB remains the scan engine. After a revision is approved, views follow the Polymarket pattern: in-memory DuckDB, `SET TimeZone = 'UTC'`, GCS secret from `gcloud auth print-access-token`, `read_parquet` with the hive type override, and `ATTACH` of PostgreSQL read-only as `pg` for the crosswalk and this catalog. Until approval, the catalog rows say `blocked` and no NBA research view is registered.

The enforcement boundary in the opening of this document is part of the catalog contract. An agent that proposes a feature must cite `dataset_name`, `source_revision`, the temporal predicate, and the validation run. The pipeline that materializes the feature checks those citations against the tables. A citation the agent wrote is not evidence the check passed.

---

## 10. Outstanding licensing and technical dependencies

No dataset in the publisher catalog is `approved` for TradeLab research. The licensing audit’s classifications are the contract’s `license_classification` values. Private storage in `gs://tradelab-data-lake` does not change them. Building a feature from a restricted source does not make the feature approved.

| Source key | Datasets | Classification | Blocker, as audited |
| --- | --- | --- | --- |
| `stats` | `games`, `schedule`, `team_seasons`, `player_seasons`, `players`, `team_game_logs`, `player_game_logs`, `player_season_stats` and per-mode views, `game_rotations`, `game_events`, `player_game_status`, `injury_report`, `rosters_daily` | `restricted` | NBA.com Terms of Use §9: gambling use, comprehensive statistics database, and archived play-by-play, without prior written consent. Official injury PDFs are under the same terms. |
| `espn` | `four_factors`, `player_box`, `team_box`, `player_details`, `net_pts_season`, `espn_injuries`, and the ESPN rows inside `betting_lines` | `restricted` | Disney terms: personal noncommercial use, no automated database, no machine-learning use. |
| `bbref` | `bbref_team_stats`, `bbref_salaries` | `restricted` | Sports Reference §5(11): no model training or machine-learning methods that predict, classify, label, or score. |
| `ctg` | `ctg_team_summary` | `unknown` | Terms reserve the intellectual property and do not grant this use. |
| `dunksandthrees` | `epm`, `epm_predictive`, `epm_daily`, `epm_predictive_daily`, `team_epm`, `team_epm_daily` | `restricted` | Reproduction limited to personal, non-commercial local extracts. Scraping is prohibited. Paid history back to 2001-02 is not in the public pages. |
| `openrapm` | `openrapm`, `team_openrapm`, `team_openrapm_daily` | `unknown` | Credited analysis and a git clone are allowed. Full-table republication and AI crawling for training are prohibited. Whether NBA.com §9 still applies to ratings computed from NBA play-by-play is unresolved. |
| `betting_lines` as one file | `sbr`, `odds_api_consensus`, ESPN `100` and `58` | `restricted` | The file mixes three origins. ESPN rows and the redistributed Odds API consensus are not a permitted acquisition. Sportsbook Review’s own terms page returned HTTP 403 in the licensing audit and stay unresolved inside an already restricted file. |

The licensing audit’s conditional alternative is a direct The Odds API subscription under that vendor’s terms (retention, research, and model training allowed; resale of the raw feed prohibited). That feed would be a new dataset identity. It is not `betting_lines` where `provider_id = odds_api_consensus`, and it is not the hoopR Parquet. This contract does not define that feed’s columns.

Technical dependencies a later ingest inherits from the current platform:

- DuckDB with `httpfs` and `postgres`, GCS bearer tokens refreshed inside an hour (`refresh_gcs` in `query.catalog`).
- Publisher layout `https://basketball-data.billmill.org/nba/<source>/<dataset>/season=<end-year>/data.parquet` and catalog `nba/nba.duckdb`. The GitHub repository has no license. A repository license would not grant the underlying statistics.
- Publisher refresh: stats and ESPN about every four hours, other sources daily. Finished seasons are not rewritten, except OpenRAPM when `built` changes. TradeLab revisions are immutable copies, so a publisher refresh becomes a new `revision=` prefix.
- Polymarket events and markets in PostgreSQL, prices and trades in the existing GCS revision. This contract does not move them.

Not in the publisher catalog, and not given invented schemas here: hustle and player-tracking tables, player props, alternate lines, live odds, play-by-play with a wall clock, pre-tip starting lineups with a publication timestamp, and the full 15-minute injury-PDF series (the published `injury_report` keeps the last report before tip for past days).

---

## 11. Unresolved design decisions

These remain unresolved after the overlap audit, the licensing audit, and the public dictionary. The contract’s rules above are the behavior until a later revision closes them.

1. **Written grants.** NBA.com §9 consent for prediction-market research and private storage; whether §9 follows OpenRAPM and similar derived ratings; OpenRAPM “analysis” versus model training and whether a private GCS copy of the full table is republication; Disney’s terms applied to facts; Cleaning the Glass written permission; Sportsbook Review terms (page not retrieved); Dunks & Threes beyond personal local extracts; the commercial character of TradeLab against personal-use clauses. Genius Sports, Stats Perform, and a negotiated Sportradar feed were not read. Sportradar’s public developer terms prohibit gambling use without written approval.

2. **The two 2,733 cohorts.** Set A (in-window pair-slug events) and set B (exact scheduled-start events, not limited to the window) are not identified as the same events. Distinct `game_id` cardinality inside set B was not published. The cup final has equal clocks and a manual method; promotion out of `candidate_unresolved` is not decided. The integer 71 is not an audit statistic.

3. **Scheduled-start zone conversion.** `schedule.start_time` and `injury_report.report_time` are publisher `timestamptz` values. The dictionary says the injury header is Eastern and that `start_time` is the scheduled tip. The opening-night sample matches 7:30 PM US Eastern. The conversion from `scheduleleaguev2` and from the PDF header was not re-implemented in this workspace. A season-by-season DST check is still open. Description text that says EST on an EDT night is a different field and is not a reason to rezone `start_time`.

4. **Odds semantics.** Whether ESPN `close_*` for `provider_id` `100` and `58` equals the last pre-tip price is unresolved. The dictionary says close is the book’s last line when ESPN has no separate close, and the fetch is after the game is final. The Odds API consensus method claims a pre-tip median and stores no snapshot time. Sportsbook Review repairs (swapped spread and total, bubble dates, null impossible values) are publisher transforms already baked into the Parquet; the pre-repair values are not in that file.

5. **Injury-report completeness.** Past days store the last report before tip, not every PDF. The change to 15-minute reports on 2025-12-22 is a sampling gap. Three `game_id`s inside the 3,583-game comparison were not identified. October 2026 preseason is absent. Whether earlier preseasons appear was left open by the licensing audit and is a coverage check at a future ingest. Name matching drops players who are not in `player_seasons`. `NOT YET SUBMITTED` teams have no rows.

6. **Box-score holes whose ids are unknown.** Two 2026 regular-season games and one 2027 regular-season game are in `games` and absent from `player_box`. `four_factors`, `team_box`, and `player_details` were not given their own distinct-game counts.

7. **Percentage scale on NBA advanced columns** (`usg_pct` and the other `_pct` fields on game logs and `player_season_stats`). EPM fractions and Basketball-Reference’s 11.2 scale are stated. The NBA advanced scale is not stated column by column. Do not rescale. A lossless cast of betting `DOUBLE` values to `numeric` was not proven; curated lines keep `double precision`.

8. **Exhaustive counting-stat names** on `team_game_logs` and `player_game_logs`. The dictionary prints an ellipsis. The footer schema at registration is the list. This contract does not invent the omitted names.

9. **`game_events.person_id` versus `player_id`.** Coaches and replay rows share the column. No discriminator is specified here, so curated data does not copy the column into `player_id`.

10. **Schedule snapshot.** Seasons 1997–2026 were fetched once in November 2026. Postponements are visible as the final schedule. The original announced tip, as of a market timestamp, is not a column. Do not infer it. January 2025 postponements outside the one-day match window stay unmatched.

11. **Publisher `metadata.json` example.** The dictionary’s sample JSON shows `games.first_season` 2010. The overlap audit queried `first_season` 1997 and `game_date` from 1996-11-01. This contract uses the queried catalog, not that sample.

12. **DuckDB hive typing and join ownership are decided, with one leftover.** Fact scans stay in DuckDB; metadata stays in PostgreSQL. Views must pass `hive_types = {'season': 'INTEGER'}`. What remains open is only a wall-clock alignment of play-by-play to Polymarket prints. The structured fields do not support it, and this contract does not add a synthetic clock.
