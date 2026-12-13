-- NBA catalog metadata. Additive only.
-- Does not ALTER raw.polymarket_nba_events, raw.polymarket_nba_markets,
-- raw.lake_datasets, or raw.lake_files. Does not recreate dropped price or
-- trade tables. Does not write Cloud Storage objects or fact rows.
--
-- Target: local TradeLab PostgreSQL "tradelab" on 127.0.0.1:55432.
-- UNIQUE NULLS NOT DISTINCT requires PostgreSQL 15+. The Compose image is 18.
-- No RLS and no anon grants.
-- Surrogate keys use bigserial. NBA identifiers stay text.
-- One table covers every season. Season is a column, not a child table.
--
-- License decision 2026-12-12: the user confirmed license_status approved for
-- every in-scope publisher NBA dataset. license_status is independent of
-- data_quality_status and temporal_eligibility. An approved license does not
-- approve pregame, live, or every modeling use. The research-status view
-- stays blocked unless an explicit approval row exists AND validation passed.

CREATE SCHEMA IF NOT EXISTS raw;

-- Season label used by Polymarket (2025-26) from the publisher end year (2026).
-- Returns null when the end year is null. Does not invent a season.
CREATE OR REPLACE FUNCTION raw.nba_season_label(season_end_year integer)
RETURNS text
LANGUAGE sql
IMMUTABLE
STRICT
AS $$
  SELECT (season_end_year - 1)::text
    || '-'
    || lpad((season_end_year % 100)::text, 2, '0');
$$;

COMMENT ON FUNCTION raw.nba_season_label(integer) IS
  'Polymarket season label from an NBA end year. 2026 -> 2025-26. Null in, null out.';

CREATE TABLE IF NOT EXISTS raw.dataset_definitions (
    dataset_definition_id bigserial PRIMARY KEY,
    dataset_name text NOT NULL UNIQUE,
    source_dataset text NOT NULL,
    source_key text NOT NULL,
    layer text NOT NULL,
    grain text NOT NULL,
    description text NOT NULL,
    primary_key_columns text[] NOT NULL,
    season_partitioned boolean NOT NULL,
    season_end_year_min integer,
    season_end_year_max integer,
    license_classification text NOT NULL,
    license_status text NOT NULL,
    license_decision_on date NOT NULL,
    license_decision_note text NOT NULL,
    data_quality_status text NOT NULL DEFAULT 'pending',
    temporal_eligibility text NOT NULL,
    source_url text,
    column_inventory text NOT NULL,
    coverage_note text,
    missing_data_note text,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT dataset_definitions_layer_chk CHECK (
        layer IN ('raw_source_parquet', 'catalog_table', 'derived_view')
    ),
    CONSTRAINT dataset_definitions_license_chk CHECK (
        license_classification IN (
            'restricted', 'unknown', 'conditional', 'approved', 'out_of_scope'
        )
    ),
    CONSTRAINT dataset_definitions_license_status_chk CHECK (
        license_status IN (
            'restricted', 'unknown', 'conditional', 'approved', 'out_of_scope'
        )
    ),
    CONSTRAINT dataset_definitions_license_fields_agree_chk CHECK (
        license_status = license_classification
    ),
    CONSTRAINT dataset_definitions_quality_chk CHECK (
        data_quality_status IN ('pending', 'pass', 'fail')
    ),
    CONSTRAINT dataset_definitions_temporal_eligibility_chk CHECK (
        temporal_eligibility IN (
            'identity_no_tip_clock',
            'scheduled_tip_not_actual',
            'identity_no_event_time',
            'identity_latest_name_only',
            'postgame_results_prior_game_lag_only',
            'postgame_label_not_pregame_status',
            'game_clock_not_utc',
            'publication_time_before_prediction',
            'collection_date_after_price_window',
            'collection_time_not_interchangeable_with_update',
            'retrospective_season_aggregate',
            'retrospective_lines_no_availability_clock',
            'no_publication_timestamp',
            'retrospective_single_scrape_date',
            'retrospective_season_snapshot',
            'retrospective_snapshot_dates_only',
            'fetch_date_after_price_window',
            'retrospective_refit_single_built_date',
            'no_price_window_overlap',
            'derived_view_not_a_source_file'
        )
    ),
    CONSTRAINT dataset_definitions_inventory_chk CHECK (
        column_inventory IN ('dictionary_named', 'dictionary_partial')
    ),
    CONSTRAINT dataset_definitions_season_span_chk CHECK (
        season_end_year_min IS NULL
        OR season_end_year_max IS NULL
        OR season_end_year_min <= season_end_year_max
    )
);

COMMENT ON TABLE raw.dataset_definitions IS
  'Stable NBA catalog identity. license_status, data_quality_status, and temporal_eligibility are independent. An approved license does not validate data quality and does not approve pregame or live use.';

CREATE TABLE IF NOT EXISTS raw.dataset_columns (
    column_id bigserial PRIMARY KEY,
    dataset_definition_id bigint NOT NULL
        REFERENCES raw.dataset_definitions (dataset_definition_id),
    column_name text NOT NULL,
    sql_type text NOT NULL,
    nullable boolean NOT NULL,
    temporal_class text,
    unit text,
    definition text NOT NULL,
    is_primary_key boolean NOT NULL DEFAULT false,
    references_dataset text,
    references_columns text[],
    CONSTRAINT dataset_columns_name_uniq UNIQUE (dataset_definition_id, column_name),
    CONSTRAINT dataset_columns_temporal_chk CHECK (
        temporal_class IS NULL
        OR temporal_class IN (
            'actual_event_time',
            'publication_time',
            'scheduled_time',
            'game_clock_elapsed',
            'calendar_date',
            'collection_time',
            'ingested_time',
            'retrospective'
        )
    )
);

CREATE INDEX IF NOT EXISTS dataset_columns_dataset_definition_id_idx
    ON raw.dataset_columns (dataset_definition_id);

COMMENT ON TABLE raw.dataset_columns IS
  'Column semantics for agents. temporal_class is null for measurements that are not times.';

CREATE TABLE IF NOT EXISTS raw.dataset_column_mappings (
    mapping_id bigserial PRIMARY KEY,
    dataset_definition_id bigint NOT NULL
        REFERENCES raw.dataset_definitions (dataset_definition_id),
    source_column text NOT NULL,
    canonical_column text NOT NULL,
    transform text NOT NULL,
    notes text,
    CONSTRAINT dataset_column_mappings_uniq
        UNIQUE (dataset_definition_id, source_column, canonical_column),
    CONSTRAINT dataset_column_mappings_transform_chk CHECK (
        transform IN ('identity', 'rename', 'season_label', 'unmapped')
    )
);

CREATE INDEX IF NOT EXISTS dataset_column_mappings_dataset_definition_id_idx
    ON raw.dataset_column_mappings (dataset_definition_id);

COMMENT ON TABLE raw.dataset_column_mappings IS
  'Source column to canonical column. identity means the source column is the canonical field. season_label applies raw.nba_season_label only when season is non-null.';

CREATE TABLE IF NOT EXISTS raw.dataset_temporal_rules (
    temporal_rule_id bigserial PRIMARY KEY,
    dataset_definition_id bigint NOT NULL
        REFERENCES raw.dataset_definitions (dataset_definition_id),
    use_name text NOT NULL,
    allowed boolean NOT NULL,
    predicate_sql text,
    lag_rule text NOT NULL,
    CONSTRAINT dataset_temporal_rules_uniq UNIQUE (dataset_definition_id, use_name),
    CONSTRAINT dataset_temporal_rules_use_chk CHECK (
        use_name IN (
            'pregame_prediction',
            'live_prediction',
            'postgame_analysis',
            'historical_performance',
            'sportsbook_comparison'
        )
    ),
    CONSTRAINT dataset_temporal_rules_predicate_chk CHECK (
        allowed = false OR predicate_sql IS NOT NULL
    )
);

CREATE INDEX IF NOT EXISTS dataset_temporal_rules_dataset_definition_id_idx
    ON raw.dataset_temporal_rules (dataset_definition_id);

COMMENT ON TABLE raw.dataset_temporal_rules IS
  'Per-dataset research uses. Pipelines enforce predicate_sql. An agent prompt does not.';

CREATE TABLE IF NOT EXISTS raw.nba_file_partitions (
    file_id bigint PRIMARY KEY
        REFERENCES raw.lake_files (file_id) ON DELETE CASCADE,
    season_end_year integer,
    season_label text,
    source_updated_at timestamptz,
    crc32c text,
    CONSTRAINT nba_file_partitions_label_chk CHECK (
        season_end_year IS NULL
        OR season_label = raw.nba_season_label(season_end_year)
    )
);

COMMENT ON TABLE raw.nba_file_partitions IS
  'End-year integer for an NBA object already registered in raw.lake_files. source_season on that table holds the Polymarket-style label. players has a null season.';

CREATE TABLE IF NOT EXISTS raw.validation_check_definitions (
    check_name text PRIMARY KEY,
    required boolean NOT NULL,
    description text NOT NULL
);

COMMENT ON TABLE raw.validation_check_definitions IS
  'Required gates. A fail blocks raw.dataset_research_approvals decision approved.';

CREATE TABLE IF NOT EXISTS raw.dataset_validation_runs (
    validation_run_id bigserial PRIMARY KEY,
    dataset_definition_id bigint NOT NULL
        REFERENCES raw.dataset_definitions (dataset_definition_id),
    lake_dataset_id bigint
        REFERENCES raw.lake_datasets (dataset_id),
    source_revision text NOT NULL,
    curated_revision text,
    started_at timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz,
    overall_result text NOT NULL DEFAULT 'pending',
    notes text,
    CONSTRAINT dataset_validation_runs_result_chk CHECK (
        overall_result IN ('pending', 'pass', 'fail')
    ),
    CONSTRAINT dataset_validation_runs_revision_uniq
        UNIQUE NULLS NOT DISTINCT (dataset_definition_id, source_revision, curated_revision)
);

CREATE INDEX IF NOT EXISTS dataset_validation_runs_dataset_definition_id_idx
    ON raw.dataset_validation_runs (dataset_definition_id);

CREATE INDEX IF NOT EXISTS dataset_validation_runs_lake_dataset_id_idx
    ON raw.dataset_validation_runs (lake_dataset_id);

COMMENT ON TABLE raw.dataset_validation_runs IS
  'One validation execution for one dataset revision. overall_result pass is necessary for research approval and is not sufficient while the license is restricted or unknown.';

CREATE TABLE IF NOT EXISTS raw.dataset_validation_checks (
    validation_check_id bigserial PRIMARY KEY,
    validation_run_id bigint NOT NULL
        REFERENCES raw.dataset_validation_runs (validation_run_id) ON DELETE CASCADE,
    check_name text NOT NULL
        REFERENCES raw.validation_check_definitions (check_name),
    result text NOT NULL,
    observed jsonb,
    expected jsonb,
    exception_id bigint,
    CONSTRAINT dataset_validation_checks_uniq UNIQUE (validation_run_id, check_name),
    CONSTRAINT dataset_validation_checks_result_chk CHECK (
        result IN ('pass', 'fail', 'pass_with_exception', 'not_run')
    )
);

CREATE INDEX IF NOT EXISTS dataset_validation_checks_validation_run_id_idx
    ON raw.dataset_validation_checks (validation_run_id);

CREATE INDEX IF NOT EXISTS dataset_validation_checks_check_name_idx
    ON raw.dataset_validation_checks (check_name);

COMMENT ON TABLE raw.dataset_validation_checks IS
  'Pass, fail, or pass-with-exception for one gate. Failures keep the dataset blocked.';

CREATE TABLE IF NOT EXISTS raw.dataset_validation_exceptions (
    exception_id bigserial PRIMARY KEY,
    dataset_definition_id bigint NOT NULL
        REFERENCES raw.dataset_definitions (dataset_definition_id),
    check_name text NOT NULL
        REFERENCES raw.validation_check_definitions (check_name),
    exception_key text NOT NULL,
    description text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT dataset_validation_exceptions_uniq
        UNIQUE (dataset_definition_id, check_name, exception_key)
);

CREATE INDEX IF NOT EXISTS dataset_validation_exceptions_dataset_definition_id_idx
    ON raw.dataset_validation_exceptions (dataset_definition_id);

COMMENT ON TABLE raw.dataset_validation_exceptions IS
  'Named gaps. pass_with_exception is valid only when the check points at one of these rows.';

ALTER TABLE raw.dataset_validation_checks
    DROP CONSTRAINT IF EXISTS dataset_validation_checks_exception_fk;

ALTER TABLE raw.dataset_validation_checks
    ADD CONSTRAINT dataset_validation_checks_exception_fk
    FOREIGN KEY (exception_id)
    REFERENCES raw.dataset_validation_exceptions (exception_id);

-- ALTER TABLE ... ADD CONSTRAINT has no IF NOT EXISTS. The DROP/ADD pair
-- makes a second application of this draft replace the same foreign key.
-- PostgreSQL allows DROP CONSTRAINT IF NOT EXISTS.

CREATE TABLE IF NOT EXISTS raw.dataset_research_approvals (
    approval_id bigserial PRIMARY KEY,
    validation_run_id bigint NOT NULL
        REFERENCES raw.dataset_validation_runs (validation_run_id),
    decision text NOT NULL,
    reason text NOT NULL,
    decided_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT dataset_research_approvals_decision_chk CHECK (
        decision IN ('blocked', 'approved')
    )
);

CREATE INDEX IF NOT EXISTS dataset_research_approvals_validation_run_id_idx
    ON raw.dataset_research_approvals (validation_run_id);

COMMENT ON TABLE raw.dataset_research_approvals IS
  'Research gate. decision approved is rejected unless the license is approved and every required check passed or has an exception. License approval alone does not insert or imply this decision. It does not grant pregame or live use.';

CREATE OR REPLACE FUNCTION raw.enforce_dataset_research_approval()
RETURNS trigger
LANGUAGE plpgsql
AS $fn$
DECLARE
    license_classification text;
    overall_result text;
    blocking_checks integer;
BEGIN
    IF NEW.decision = 'blocked' THEN
        RETURN NEW;
    END IF;

    SELECT d.license_classification, r.overall_result
      INTO license_classification, overall_result
    FROM raw.dataset_validation_runs AS r
    JOIN raw.dataset_definitions AS d
      ON d.dataset_definition_id = r.dataset_definition_id
    WHERE r.validation_run_id = NEW.validation_run_id;

    IF license_classification IS DISTINCT FROM 'approved' THEN
        RAISE EXCEPTION
            'research approval requires license_classification approved (validation_run_id %)',
            NEW.validation_run_id;
    END IF;

    IF overall_result IS DISTINCT FROM 'pass' THEN
        RAISE EXCEPTION
            'research approval requires overall_result pass (validation_run_id %)',
            NEW.validation_run_id;
    END IF;

    SELECT count(*)
      INTO blocking_checks
    FROM raw.validation_check_definitions AS def
    WHERE def.required
      AND NOT EXISTS (
          SELECT 1
          FROM raw.dataset_validation_checks AS c
          WHERE c.validation_run_id = NEW.validation_run_id
            AND c.check_name = def.check_name
            AND (
                c.result = 'pass'
                OR (
                    c.result = 'pass_with_exception'
                    AND c.exception_id IS NOT NULL
                )
            )
      );

    IF blocking_checks > 0 THEN
        RAISE EXCEPTION
            'research approval blocked by % required check(s) (validation_run_id %)',
            blocking_checks,
            NEW.validation_run_id;
    END IF;

    RETURN NEW;
END;
$fn$;

DROP TRIGGER IF EXISTS dataset_research_approvals_enforce
    ON raw.dataset_research_approvals;

CREATE TRIGGER dataset_research_approvals_enforce
    BEFORE INSERT OR UPDATE ON raw.dataset_research_approvals
    FOR EACH ROW
    EXECUTE FUNCTION raw.enforce_dataset_research_approval();

CREATE OR REPLACE VIEW raw.dataset_research_status AS
SELECT
    d.dataset_definition_id,
    d.dataset_name,
    d.source_dataset,
    d.source_key,
    d.layer,
    d.grain,
    d.license_classification,
    d.license_status,
    d.license_decision_on,
    d.data_quality_status,
    d.temporal_eligibility,
    d.season_end_year_min,
    d.season_end_year_max,
    d.column_inventory,
    CASE
        WHEN latest.decision = 'approved'
             AND d.license_status = 'approved'
             AND latest.overall_result = 'pass'
        THEN 'approved'
        ELSE 'blocked'
    END AS research_approval,
    latest.validation_run_id,
    latest.overall_result,
    latest.source_revision
FROM raw.dataset_definitions AS d
LEFT JOIN LATERAL (
    SELECT
        a.decision,
        r.validation_run_id,
        r.overall_result,
        r.source_revision
    FROM raw.dataset_research_approvals AS a
    JOIN raw.dataset_validation_runs AS r
      ON r.validation_run_id = a.validation_run_id
    WHERE r.dataset_definition_id = d.dataset_definition_id
    ORDER BY a.decided_at DESC, a.approval_id DESC
    LIMIT 1
) AS latest ON true;

COMMENT ON VIEW raw.dataset_research_status IS
  'License, data quality, and temporal eligibility are separate columns. research_approval is blocked unless an explicit approval row exists, the license is approved, and overall_result is pass. An approved license does not flip research_approval or temporal_eligibility.';

CREATE TABLE IF NOT EXISTS raw.nba_identity_map (
    identity_map_id bigserial PRIMARY KEY,
    entity_kind text NOT NULL,
    source_name text NOT NULL,
    source_id text NOT NULL,
    season_end_year integer,
    resolution text NOT NULL,
    nba_abbrev text,
    nba_entity_id text,
    method text NOT NULL,
    notes text,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT nba_identity_map_kind_chk CHECK (entity_kind IN ('team', 'player')),
    CONSTRAINT nba_identity_map_resolution_chk CHECK (
        resolution IN ('mapped', 'unresolved')
    ),
    CONSTRAINT nba_identity_map_resolution_values_chk CHECK (
        (
            resolution = 'mapped'
            AND (nba_abbrev IS NOT NULL OR nba_entity_id IS NOT NULL)
        )
        OR (
            resolution = 'unresolved'
            AND nba_entity_id IS NULL
        )
    ),
    CONSTRAINT nba_identity_map_uniq
        UNIQUE NULLS NOT DISTINCT (entity_kind, source_name, source_id, season_end_year)
);

CREATE INDEX IF NOT EXISTS nba_identity_map_nba_entity_id_idx
    ON raw.nba_identity_map (nba_entity_id);

COMMENT ON TABLE raw.nba_identity_map IS
  'Source aliases for NBA ids. Names are not keys. Abbreviations are not unique inside a season. nba_entity_id stays null until a team_seasons or players row is cited.';

CREATE TABLE IF NOT EXISTS raw.polymarket_observation_windows (
    window_id text PRIMARY KEY,
    source_revision text NOT NULL,
    price_min_timestamp_utc timestamptz NOT NULL,
    price_max_timestamp_utc timestamptz NOT NULL,
    trade_min_timestamp_utc timestamptz NOT NULL,
    trade_max_timestamp_utc timestamptz NOT NULL,
    game_date_start date NOT NULL,
    game_date_end date NOT NULL,
    notes text NOT NULL,
    CONSTRAINT polymarket_observation_windows_bounds_chk CHECK (
        price_min_timestamp_utc <= price_max_timestamp_utc
        AND trade_min_timestamp_utc <= trade_max_timestamp_utc
        AND game_date_start <= game_date_end
    )
);

COMMENT ON TABLE raw.polymarket_observation_windows IS
  'Quoted Polymarket snapshot bounds. The overlap audit read these from the lake manifest and did not scan Parquet.';

CREATE TABLE IF NOT EXISTS raw.nba_game_crosswalk (
    crosswalk_id bigserial PRIMARY KEY,
    audit_id text NOT NULL,
    polymarket_event_id text
        REFERENCES raw.polymarket_nba_events (event_id),
    polymarket_slug text,
    polymarket_season_label text,
    polymarket_game_start_time_text text,
    polymarket_game_start_time_utc timestamptz,
    nba_game_id text,
    nba_season_end_year integer,
    nba_game_date date,
    nba_scheduled_start_utc timestamptz,
    nba_home_team_id text,
    nba_away_team_id text,
    nba_game_type text,
    match_method text NOT NULL,
    start_time_delta_seconds double precision,
    start_time_equal boolean NOT NULL,
    price_window_start date NOT NULL,
    price_window_end date NOT NULL,
    inside_price_window boolean,
    match_status text NOT NULL,
    validation_result text NOT NULL DEFAULT 'not_run',
    notes text,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT nba_game_crosswalk_game_id_chk CHECK (
        nba_game_id IS NULL OR nba_game_id ~ '^[0-9]{10}$'
    ),
    CONSTRAINT nba_game_crosswalk_team_id_chk CHECK (
        (nba_home_team_id IS NULL OR nba_home_team_id ~ '^[0-9]+$')
        AND (nba_away_team_id IS NULL OR nba_away_team_id ~ '^[0-9]+$')
    ),
    CONSTRAINT nba_game_crosswalk_method_chk CHECK (
        match_method IN (
            'slug_date',
            'slug_previous_day',
            'slug_next_day',
            'game_start_eastern_date',
            'nickname_moneyline',
            'play_in_bounded_window',
            'cup_final_manual',
            'unmatched'
        )
    ),
    CONSTRAINT nba_game_crosswalk_status_chk CHECK (
        match_status IN (
            'high_confidence',
            'candidate_unresolved',
            'rejected_ambiguous',
            'unmatched_polymarket',
            'unmatched_nba'
        )
    ),
    CONSTRAINT nba_game_crosswalk_validation_chk CHECK (
        validation_result IN ('not_run', 'pass', 'fail')
    ),
    CONSTRAINT nba_game_crosswalk_window_chk CHECK (
        price_window_start <= price_window_end
        AND (
            nba_game_date IS NULL
            OR inside_price_window = (
                nba_game_date BETWEEN price_window_start AND price_window_end
            )
        )
    ),
    CONSTRAINT nba_game_crosswalk_delta_chk CHECK (
        (
            (
                polymarket_game_start_time_utc IS NULL
                OR nba_scheduled_start_utc IS NULL
            )
            AND start_time_delta_seconds IS NULL
            AND start_time_equal = false
        )
        OR (
            polymarket_game_start_time_utc IS NOT NULL
            AND nba_scheduled_start_utc IS NOT NULL
            AND start_time_delta_seconds = EXTRACT(
                EPOCH FROM (
                    polymarket_game_start_time_utc - nba_scheduled_start_utc
                )
            )
            AND start_time_equal = (
                polymarket_game_start_time_utc = nba_scheduled_start_utc
            )
        )
    ),
    CONSTRAINT nba_game_crosswalk_high_confidence_chk CHECK (
        match_status <> 'high_confidence'
        OR (
            match_method IN (
                'slug_date',
                'slug_previous_day',
                'slug_next_day',
                'game_start_eastern_date'
            )
            AND polymarket_event_id IS NOT NULL
            AND nba_game_id IS NOT NULL
            AND polymarket_game_start_time_utc IS NOT NULL
            AND nba_scheduled_start_utc IS NOT NULL
            AND start_time_equal
            AND start_time_delta_seconds = 0
        )
    )
);

CREATE UNIQUE INDEX IF NOT EXISTS nba_game_crosswalk_event_high_confidence_uidx
    ON raw.nba_game_crosswalk (audit_id, polymarket_event_id)
    WHERE match_status = 'high_confidence' AND polymarket_event_id IS NOT NULL;

CREATE UNIQUE INDEX IF NOT EXISTS nba_game_crosswalk_game_high_confidence_uidx
    ON raw.nba_game_crosswalk (audit_id, nba_game_id)
    WHERE match_status = 'high_confidence' AND nba_game_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS nba_game_crosswalk_event_id_idx
    ON raw.nba_game_crosswalk (polymarket_event_id);

CREATE INDEX IF NOT EXISTS nba_game_crosswalk_nba_game_id_idx
    ON raw.nba_game_crosswalk (nba_game_id);

CREATE INDEX IF NOT EXISTS nba_game_crosswalk_match_status_idx
    ON raw.nba_game_crosswalk (audit_id, match_status);

COMMENT ON TABLE raw.nba_game_crosswalk IS
  'NBA schedule game to Polymarket event. High confidence requires equal scheduled timestamps, a pair-slug method, and one-to-one ids. Ambiguous pairs stay candidate_unresolved. The expected high-confidence count for audit overlap-2026-12-12 is 2733.';

COMMENT ON COLUMN raw.nba_game_crosswalk.nba_game_id IS
  'NBA game id stored as text. Leading zeros are significant.';

COMMENT ON COLUMN raw.nba_game_crosswalk.polymarket_game_start_time_text IS
  'Original Polymarket game_start_time text, kept beside the parsed timestamptz.';

COMMENT ON COLUMN raw.nba_game_crosswalk.start_time_delta_seconds IS
  'Difference of the two stored timestamps. Null when either timestamp is null. Not a game-clock conversion.';

-- Gate catalog. ON CONFLICT keeps a re-application from duplicating names.
INSERT INTO raw.validation_check_definitions (check_name, required, description)
VALUES
    ('source_checksum', true, 'Object SHA-256, byte size, and GCS crc32c match the manifest. Revisions are immutable.'),
    ('row_count', true, 'Parquet footer row counts match raw.lake_files and the captured publisher metadata.'),
    ('schema_type', true, 'Footer names and types match the registered schema. Identifiers are strings.'),
    ('primary_key_uniqueness', true, 'Row count equals the distinct primary key.'),
    ('identifier_referential', true, 'Game, team, and player ids resolve where the dictionary requires it. Orphans are counted.'),
    ('season_date_coverage', true, 'End years are contiguous. Season labels match raw.nba_season_label. Date ranges are recorded.'),
    ('null_missing', true, 'Null rates for required ids and time columns are recorded. Required nulls stay null.'),
    ('value_range_unit', true, 'Id shape, period, game clock, odds, and status vocabularies match the contract.'),
    ('duplicate_fanout', true, 'Many-to-one joins do not multiply rows. High-confidence crosswalk pairs are one-to-one.'),
    ('source_curated_reconciliation', true, 'Curated rows preserve source values, nulls, and grain.'),
    ('known_gaps_documented', true, 'Known holes have exception rows or catalog notes.'),
    ('licensing', true, 'license_status is approved for the defined storage and research license. Passing this gate does not set data_quality_status, temporal_eligibility, or research_approval, and it does not approve live or pregame use.'),
    ('temporal_semantics_registered', true, 'Every time column has a class and every research use has a predicate.'),
    ('crosswalk_reconciliation', true, 'High-confidence count is 2733 for overlap-2026-12-12, with equal timestamps and the published component counts.')
ON CONFLICT (check_name) DO UPDATE
SET required = EXCLUDED.required,
    description = EXCLUDED.description;

-- Quoted from the overlap audit manifest. Parquet was not scanned for this insert.
INSERT INTO raw.polymarket_observation_windows (
    window_id,
    source_revision,
    price_min_timestamp_utc,
    price_max_timestamp_utc,
    trade_min_timestamp_utc,
    trade_max_timestamp_utc,
    game_date_start,
    game_date_end,
    notes
) VALUES (
    'overlap-2026-12-12',
    'a093af1820a6050f6d9c02f0282b56ca52b9acad',
    '2023-12-18 19:00:03+00',
    '2026-10-08 12:59:24+00',
    '2023-12-18 19:33:59+00',
    '2026-10-08 13:07:44+00',
    DATE '2023-12-18',
    DATE '2026-10-08',
    'Bounds quoted from docs/data_sources/nba_polymarket_overlap_audit.md. The audit read the lake manifest and did not scan Parquet.'
) ON CONFLICT (window_id) DO NOTHING;

-- Abbreviation aliases the overlap audit verified. Team ids are not invented.
INSERT INTO raw.nba_identity_map (
    entity_kind, source_name, source_id, season_end_year,
    resolution, nba_abbrev, nba_entity_id, method, notes
) VALUES
    ('team', 'polymarket_slug', 'PHO', NULL, 'mapped', 'PHX', NULL,
     'overlap_audit_2026-12-12',
     'Slug code PHO matched franchise abbreviation PHX.'),
    ('team', 'polymarket_slug', 'WSH', NULL, 'mapped', 'WAS', NULL,
     'overlap_audit_2026-12-12',
     'Slug code WSH matched franchise abbreviation WAS.'),
    ('team', 'polymarket_slug', 'CGS', NULL, 'unresolved', NULL, NULL,
     'overlap_audit_2026-12-12', 'All-star exhibition code with no franchise team_id.'),
    ('team', 'polymarket_slug', 'CRS', NULL, 'unresolved', NULL, NULL,
     'overlap_audit_2026-12-12', 'All-star exhibition code with no franchise team_id.'),
    ('team', 'polymarket_slug', 'KYS', NULL, 'unresolved', NULL, NULL,
     'overlap_audit_2026-12-12', 'All-star exhibition code with no franchise team_id.'),
    ('team', 'polymarket_slug', 'SOG', NULL, 'unresolved', NULL, NULL,
     'overlap_audit_2026-12-12', 'All-star exhibition code with no franchise team_id.'),
    ('team', 'polymarket_slug', 'STARS', NULL, 'unresolved', NULL, NULL,
     'overlap_audit_2026-12-12', 'All-star exhibition code with no franchise team_id.'),
    ('team', 'polymarket_slug', 'STRIPES', NULL, 'unresolved', NULL, NULL,
     'overlap_audit_2026-12-12', 'All-star exhibition code with no franchise team_id.'),
    ('team', 'polymarket_slug', 'WORLD', NULL, 'unresolved', NULL, NULL,
     'overlap_audit_2026-12-12', 'All-star exhibition code with no franchise team_id.')
ON CONFLICT (entity_kind, source_name, source_id, season_end_year) DO NOTHING;
