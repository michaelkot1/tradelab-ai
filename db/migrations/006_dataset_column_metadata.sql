-- Column metadata additions for raw.dataset_columns. Additive only.
-- Five nullable columns. No existing column, constraint, row, or default
-- changes. A second run is a no-op (ADD COLUMN IF NOT EXISTS).
--
-- These hold what query/semantics.py already knows, so PostgreSQL stays the
-- single registry (agents read it, semantics.py is only the authoring source
-- that query/metadata_sync.py writes from):
--   timestamp_role      which canonical clock the column is (market_timestamp_utc,
--                       scheduled_start_time_utc, game_clock_seconds, ...)
--   origin              source_native | derived_view  (curated copies and view
--                       columns are not registered rows; the API labels them)
--   definition_status   documented | documented_by_rule | undocumented
--   definition_source   where the text comes from
--   known_limitations   column-specific caveat, null when none is recorded
--
-- Not touched: license columns, research approval, temporal rules, lake data.

ALTER TABLE raw.dataset_columns ADD COLUMN IF NOT EXISTS timestamp_role text;
ALTER TABLE raw.dataset_columns ADD COLUMN IF NOT EXISTS origin text;
ALTER TABLE raw.dataset_columns ADD COLUMN IF NOT EXISTS definition_status text;
ALTER TABLE raw.dataset_columns ADD COLUMN IF NOT EXISTS definition_source text;
ALTER TABLE raw.dataset_columns ADD COLUMN IF NOT EXISTS known_limitations text;

COMMENT ON COLUMN raw.dataset_columns.definition_status IS
  'documented: a specific statement from the contract or publisher notes. documented_by_rule: a rule for the column class (identifier text, clock class, count). undocumented: no source definition is held, and the text says so.';

COMMENT ON COLUMN raw.dataset_columns.timestamp_role IS
  'Canonical clock role, null when the column is not a clock. Game-clock seconds are game_clock_seconds, never UTC.';
