-- Raw landing layer for the Hugging Face Polymarket NBA dataset.
-- Foreign keys are intentionally omitted so orphaned source rows can be preserved.

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS ingest;

CREATE TABLE IF NOT EXISTS ingest.schema_migrations (
    version text PRIMARY KEY,
    applied_at timestamptz NOT NULL DEFAULT now(),
    checksum text NOT NULL
);

CREATE TABLE IF NOT EXISTS raw.dataset_imports (
    import_id bigserial PRIMARY KEY,
    source_name text NOT NULL,
    source_url text NOT NULL,
    revision text NOT NULL,
    license text,
    snapshot_date date,
    downloaded_at timestamptz,
    import_started_at timestamptz,
    import_completed_at timestamptz,
    status text NOT NULL,
    notes text,
    metadata jsonb NOT NULL DEFAULT '{}'::jsonb,
    UNIQUE (source_name, revision)
);

CREATE TABLE IF NOT EXISTS raw.dataset_import_files (
    file_id bigserial PRIMARY KEY,
    import_id bigint NOT NULL REFERENCES raw.dataset_imports (import_id),
    source_filename text NOT NULL,
    dataset_group text NOT NULL,
    source_season text,
    sha256 text,
    byte_size bigint,
    source_row_count bigint,
    loaded_row_count bigint NOT NULL DEFAULT 0,
    rows_committed bigint NOT NULL DEFAULT 0,
    status text NOT NULL,
    started_at timestamptz,
    completed_at timestamptz,
    error_message text,
    UNIQUE (import_id, source_filename)
);

CREATE TABLE IF NOT EXISTS raw.polymarket_nba_events (
    event_id text PRIMARY KEY,
    slug text,
    title text,
    is_game boolean,
    series_id text,
    tags text[],
    start_date text,
    end_date text,
    start_date_utc timestamptz,
    end_date_utc timestamptz,
    closed boolean,
    closed_time text,
    closed_time_utc timestamptz,
    volume double precision,
    liquidity double precision,
    open_interest double precision,
    neg_risk boolean,
    n_markets bigint,
    description text,
    source_filename text NOT NULL,
    source_row_number bigint NOT NULL,
    source_revision text NOT NULL,
    imported_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (source_filename, source_row_number)
);

CREATE TABLE IF NOT EXISTS raw.polymarket_nba_markets (
    condition_id text PRIMARY KEY,
    market_id text,
    event_id text,
    event_slug text,
    event_title text,
    slug text,
    question text,
    group_item_title text,
    market_type text,
    player text,
    line double precision,
    outcomes text[],
    token_ids text[],
    final_prices double precision[],
    winner text,
    closed boolean,
    resolution_status text,
    game_start_time text,
    game_start_time_utc timestamptz,
    season text,
    created_at text,
    created_at_utc timestamptz,
    start_date text,
    start_date_utc timestamptz,
    end_date text,
    end_date_utc timestamptz,
    closed_time text,
    closed_time_utc timestamptz,
    volume double precision,
    volume_clob double precision,
    liquidity double precision,
    neg_risk boolean,
    description text,
    trades_coverage text,
    source_filename text NOT NULL,
    source_row_number bigint NOT NULL,
    source_revision text NOT NULL,
    imported_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (source_filename, source_row_number)
);

CREATE INDEX IF NOT EXISTS polymarket_nba_markets_event_id_idx
    ON raw.polymarket_nba_markets (event_id);
CREATE INDEX IF NOT EXISTS polymarket_nba_markets_season_idx
    ON raw.polymarket_nba_markets (season);
CREATE INDEX IF NOT EXISTS polymarket_nba_markets_trades_coverage_idx
    ON raw.polymarket_nba_markets (trades_coverage);
CREATE INDEX IF NOT EXISTS polymarket_nba_events_is_game_idx
    ON raw.polymarket_nba_events (is_game);

CREATE TABLE IF NOT EXISTS raw.polymarket_nba_prices (
    source_filename text NOT NULL,
    source_row_number bigint NOT NULL,
    source_season text NOT NULL,
    condition_id text,
    token_id text,
    fidelity text,
    timestamp_ns bigint,
    "timestamp" timestamptz,
    timestamp_utc timestamptz NOT NULL,
    price double precision,
    source_revision text NOT NULL,
    imported_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (source_filename, source_row_number, timestamp_utc)
) PARTITION BY RANGE (timestamp_utc);

CREATE TABLE IF NOT EXISTS raw.polymarket_nba_trades (
    source_filename text NOT NULL,
    source_row_number bigint NOT NULL,
    source_season text NOT NULL,
    transaction_hash text,
    condition_id text,
    token_id text,
    outcome text,
    outcome_index bigint,
    side text,
    price double precision,
    size double precision,
    timestamp_ns bigint,
    "timestamp" timestamptz,
    timestamp_utc timestamptz NOT NULL,
    wallet text,
    source_revision text NOT NULL,
    imported_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (source_filename, source_row_number, timestamp_utc)
) PARTITION BY RANGE (timestamp_utc);

DO $$
DECLARE
    cur date := DATE '2023-01-01';
    nxt date;
    suffix text;
BEGIN
    WHILE cur < DATE '2028-01-01' LOOP
        nxt := (cur + INTERVAL '1 month')::date;
        suffix := to_char(cur, 'YYYY_MM');
        EXECUTE format(
            'CREATE TABLE IF NOT EXISTS raw.polymarket_nba_prices_%s PARTITION OF raw.polymarket_nba_prices FOR VALUES FROM (%L) TO (%L)',
            suffix,
            to_char(cur, 'YYYY-MM-DD') || ' 00:00:00+00',
            to_char(nxt, 'YYYY-MM-DD') || ' 00:00:00+00'
        );
        EXECUTE format(
            'CREATE TABLE IF NOT EXISTS raw.polymarket_nba_trades_%s PARTITION OF raw.polymarket_nba_trades FOR VALUES FROM (%L) TO (%L)',
            suffix,
            to_char(cur, 'YYYY-MM-DD') || ' 00:00:00+00',
            to_char(nxt, 'YYYY-MM-DD') || ' 00:00:00+00'
        );
        cur := nxt;
    END LOOP;
END $$;

CREATE TABLE IF NOT EXISTS raw.polymarket_nba_prices_default
    PARTITION OF raw.polymarket_nba_prices DEFAULT;
CREATE TABLE IF NOT EXISTS raw.polymarket_nba_trades_default
    PARTITION OF raw.polymarket_nba_trades DEFAULT;

COMMENT ON TABLE raw.polymarket_nba_events IS
    'Raw Hugging Face Polymarket NBA events, including games and non-game markets.';
COMMENT ON TABLE raw.polymarket_nba_markets IS
    'Raw Hugging Face Polymarket NBA markets. Nested outcomes, token IDs, and final prices are preserved as arrays.';
COMMENT ON TABLE raw.polymarket_nba_prices IS
    'Raw Hugging Face Polymarket NBA price observations for the first outcome token. Opposite-token prices are not generated.';
COMMENT ON TABLE raw.polymarket_nba_trades IS
    'Raw Hugging Face Polymarket NBA trades. transaction_hash is not unique and is not used as a primary key.';
COMMENT ON COLUMN raw.polymarket_nba_prices.timestamp_ns IS
    'Original source timestamp as UTC epoch nanoseconds.';
COMMENT ON COLUMN raw.polymarket_nba_prices."timestamp" IS
    'Original source timestamp stored as timestamptz.';
COMMENT ON COLUMN raw.polymarket_nba_prices.timestamp_utc IS
    'Source timestamp converted to UTC.';
COMMENT ON COLUMN raw.polymarket_nba_trades.timestamp_ns IS
    'Original source timestamp as UTC epoch nanoseconds.';
COMMENT ON COLUMN raw.polymarket_nba_trades."timestamp" IS
    'Original source timestamp stored as timestamptz.';
COMMENT ON COLUMN raw.polymarket_nba_trades.timestamp_utc IS
    'Source timestamp converted to UTC.';
