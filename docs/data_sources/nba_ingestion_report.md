# NBA ingestion report

> Query these datasets through `query.research.ResearchCatalog`. The paths below are provenance, not the agent interface. See [../../../docs/research/research_access_layer.md](../../../docs/research/research_access_layer.md).

Source revision `dbc0914750120ff21dae42519694eaf324f043c7d620b3eeb4493a2f55e36f0f`.
GitHub commit `5e0a8663478472ab24268056bd651e32c978e1fa` (2026-12-04T13:17:15Z).
metadata.json SHA-256 `70461cfe6ab4bccf3a9373701963573758b924593a2acf1afc114bd4061d34d6`.
nba.duckdb SHA-256 `7d7c36ee468ac703789f9262fa54d909e03159d9d9a5c41d6d23903c38818977`.
Curated revision `9ff26d9018671d18d753acc72ed9b1cf020ba299b34420d4a9f6006d866f5465` (`nba-curated-v1`).

License status is **approved** for every in-scope publisher dataset by user confirmation on 2026-12-12.
That approval does not set data quality, does not approve pregame or live use, and does not make research_approval approved.

## Exclusions

- `ncaam`: Men's college basketball is a separate publisher catalog. Out of scope for this NBA lake. The exclusion is scope, not license.
- `player_season_stats_per_game`: Derived SQL view over player_season_stats. Not a separate physical source file.
- `player_season_stats_per_36`: Derived SQL view over player_season_stats. Not a separate physical source file.
- `player_season_stats_per_100`: Derived SQL view over player_season_stats. Not a separate physical source file.
- `metadata`: Publisher catalog table. Preserved as a snapshot, not registered as a fact dataset and not invented as a season Parquet.

## Datasets

| Dataset | Batch | Rows | Bytes | Quality | Overall | Temporal eligibility |
| --- | --- | ---: | ---: | --- | --- | --- |
| `players` | 1 | 4483 | 45093 | pass | pass | `identity_latest_name_only` |
| `team_seasons` | 1 | 1069 | 69530 | pass | pass | `identity_no_event_time` |
| `player_seasons` | 1 | 17977 | 210464 | pass | pass | `identity_no_event_time` |
| `games` | 1 | 40453 | 221521 | pass | pass | `identity_no_tip_clock` |
| `schedule` | 1 | 41448 | 575362 | pass | pass | `scheduled_tip_not_actual` |
| `team_game_logs` | 2 | 80906 | 4638362 | pass | pass | `postgame_results_prior_game_lag_only` |
| `player_game_logs` | 2 | 849249 | 45458966 | pass | pass | `postgame_results_prior_game_lag_only` |
| `player_season_stats` | 2 | 21161 | 4039638 | pass | pass | `retrospective_season_aggregate` |
| `player_box` | 2 | 225793 | 13016458 | pass | pass | `postgame_results_prior_game_lag_only` |
| `team_box` | 2 | 21168 | 1281409 | pass | pass | `postgame_results_prior_game_lag_only` |
| `injury_report` | 3 | 372224 | 1166806 | pass | pass | `publication_time_before_prediction` |
| `espn_injuries` | 3 | 42853 | 317399 | pass | pass | `collection_time_not_interchangeable_with_update` |
| `rosters_daily` | 3 | 19951 | 23676 | pass | pass | `collection_date_after_price_window` |
| `betting_lines` | 3 | 23555 | 270305 | pass | pass | `retrospective_lines_no_availability_clock` |
| `game_events` | 4 | 19235190 | 296308460 | pass | pass | `game_clock_not_utc` |
| `game_rotations` | 4 | 2382054 | 14277168 | pass | pass | `game_clock_not_utc` |
| `player_game_status` | 4 | 1027652 | 1752368 | pass | pass | `postgame_label_not_pregame_status` |
| `four_factors` | 4 | 188172 | 1151323 | pass | pass | `postgame_results_prior_game_lag_only` |
| `player_details` | 5 | 6651856 | 48495974 | pass | pass | `postgame_results_prior_game_lag_only` |
| `net_pts_season` | 5 | 7358 | 260534 | pass | pass | `retrospective_season_aggregate` |
| `bbref_team_stats` | 5 | 540 | 570617 | pass | pass | `retrospective_season_aggregate` |
| `bbref_salaries` | 5 | 10415 | 130573 | pass | pass | `no_publication_timestamp` |
| `ctg_team_summary` | 5 | 1112 | 136626 | pass | pass | `retrospective_single_scrape_date` |
| `epm` | 5 | 1304 | 218810 | pass | pass | `retrospective_season_snapshot` |
| `epm_predictive` | 5 | 1137 | 230768 | pass | pass | `retrospective_snapshot_dates_only` |
| `epm_daily` | 5 | 19876 | 1099627 | pass | pass | `fetch_date_after_price_window` |
| `epm_predictive_daily` | 5 | 26636 | 3503778 | pass | pass | `fetch_date_after_price_window` |
| `team_epm` | 5 | 30 | 3773 | pass | pass | `fetch_date_after_price_window` |
| `team_epm_daily` | 5 | 870 | 46165 | pass | pass | `fetch_date_after_price_window` |
| `openrapm` | 5 | 14361 | 635734 | pass | pass | `retrospective_refit_single_built_date` |
| `team_openrapm` | 5 | 30 | 3113 | pass | pass | `no_price_window_overlap` |
| `team_openrapm_daily` | 5 | 900 | 15521 | pass | pass | `no_price_window_overlap` |

## Gates

- `players`: crosswalk_reconciliation=pass
- `team_seasons`: crosswalk_reconciliation=pass
- `player_seasons`: crosswalk_reconciliation=pass
- `games`: known_gaps_documented=pass_with_exception, crosswalk_reconciliation=pass
- `schedule`: known_gaps_documented=pass_with_exception, crosswalk_reconciliation=pass
- `team_game_logs`: known_gaps_documented=pass_with_exception, crosswalk_reconciliation=pass
- `player_game_logs`: known_gaps_documented=pass_with_exception, crosswalk_reconciliation=pass
- `player_season_stats`: crosswalk_reconciliation=pass
- `player_box`: known_gaps_documented=pass_with_exception, crosswalk_reconciliation=pass
- `team_box`: crosswalk_reconciliation=pass
- `injury_report`: identifier_referential=pass against schedule.game_id, known_gaps_documented=pass_with_exception, crosswalk_reconciliation=pass
- `espn_injuries`: crosswalk_reconciliation=pass
- `rosters_daily`: crosswalk_reconciliation=pass
- `betting_lines`: known_gaps_documented=pass_with_exception, crosswalk_reconciliation=pass
- `game_events`: known_gaps_documented=pass_with_exception, crosswalk_reconciliation=pass
- `game_rotations`: known_gaps_documented=pass_with_exception, crosswalk_reconciliation=pass
- `player_game_status`: known_gaps_documented=pass_with_exception, crosswalk_reconciliation=pass
- `four_factors`: crosswalk_reconciliation=pass
- `player_details`: crosswalk_reconciliation=pass
- `net_pts_season`: crosswalk_reconciliation=pass
- `bbref_team_stats`: crosswalk_reconciliation=pass
- `bbref_salaries`: crosswalk_reconciliation=pass
- `ctg_team_summary`: known_gaps_documented=pass_with_exception, crosswalk_reconciliation=pass
- `epm`: crosswalk_reconciliation=pass
- `epm_predictive`: crosswalk_reconciliation=pass
- `epm_daily`: crosswalk_reconciliation=pass
- `epm_predictive_daily`: crosswalk_reconciliation=pass
- `team_epm`: crosswalk_reconciliation=pass
- `team_epm_daily`: crosswalk_reconciliation=pass
- `openrapm`: known_gaps_documented=pass_with_exception, crosswalk_reconciliation=pass
- `team_openrapm`: crosswalk_reconciliation=pass
- `team_openrapm_daily`: crosswalk_reconciliation=pass

## Crosswalk

Set A is in-window pair-slug matches. Set B is pair-slug matches with equal scheduled starts, not limited to the window. They are not treated as the same events.

- Pair-slug matched events: 2762
- Set A: 2733
- Set B: 2733
- Intersection: 2704
- Only A: 29
- Only B: 29
- Verified one-to-one equal starts: 2727 (this is the passing verified count; it is not raised to 2733)
- High-confidence distinct events / games: 2727 / 2727
- Candidate unresolved rows: 105
- Rejected ambiguous rows: 6
- Unmatched Polymarket: 105
- Unmatched NBA: 940

Equal scheduled starts are not actual tip-off timestamps. Game-clock seconds were not converted to UTC.

Set A and set B are the same size and are not the same events. Intersection is 2,704. Only-A is 29 (inside the price window, scheduled starts differ). Only-B is 29 (scheduled starts match, game date is outside the window).

Gate 14 passes on this reconciliation. The verified one-to-one count stays 2,727. Six pair-slug events were held out because three NBA games each had two Polymarket slugs with equal scheduled starts: `nba-gsw-den-2025-11-07` and `nba-gsw-den-2025-11-08` both equal `0022500037`; `nba-hou-sas-2025-11-07` and `nba-hou-sas-2025-11-08` both equal `0022500032`; `nba-nop-sas-2025-11-08` and `nba-nop-sas-2025-11-09` both equal `0022500188`. Both candidates stay `rejected_ambiguous`. They were not collapsed to force the count to 2,733. That gate does not fail datasets that are not the crosswalk. Games without a Polymarket market stay valid historical data.

`injury_report.game_id` is validated against `schedule`, not `games`. The 14 ids `0022600341` through `0022600354` match schedule season 2027, game date, and home or away team. They are absent from `games` because that table contains played games only. All 372,224 injury rows have `report_time` before `schedule.start_time`. Zero rows are at or after scheduled tip. No injury rows were modified. `start_time` remains scheduled tip. Live and pregame use are not approved. A report is usable for a prediction only when publication time precedes the prediction time. Absence from a report is not evidence a player is healthy.

## Storage

- Raw objects: 488 (440881386 bytes)
- Curated objects: 484 (514656967 bytes)
- GCS raw prefix: `gs://tradelab-data-lake/raw/nba/revision=dbc0914750120ff21dae42519694eaf324f043c7d620b3eeb4493a2f55e36f0f/`
- GCS curated prefix: `gs://tradelab-data-lake/curated/nba/revision=9ff26d9018671d18d753acc72ed9b1cf020ba299b34420d4a9f6006d866f5465/`

## Polymarket schema

Column fingerprint before `efe15a366b847a8a293ceedc9f5e898b` and after `efe15a366b847a8a293ceedc9f5e898b`.
Event rows before/after: 3673 / 3673.
Market rows before/after: 66056 / 66056.

## Validation after crosswalk correction

All 32 physical datasets, including `injury_report`, are validated for historical research. `temporal_eligibility` does not approve live or pregame use.

`injury_report` passes because its game id references `schedule`. The 14 ids absent from `games` are scheduled games, not invalid foreign keys. Historical research approval does not approve live or pregame use. A report is usable for a prediction only when `report_time` precedes that prediction.

Players has no publisher Parquet. `catalog/nba.duckdb` is the byte copy. `catalog/players/data.parquet` is a DuckDB export of that table, not a publisher object.

Resume: rerun `python scripts/ingest_nba_lake.py` from `tradelab-ai`. Local files under `/tmp/tradelab-nba-staging` with a matching SHA-256 are not downloaded again. GCS objects with a matching MD5 and size are not overwritten.
