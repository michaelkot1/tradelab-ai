-- Manifests for immutable Parquet lake datasets.
-- Price and trade PostgreSQL tables are not modified by this migration.

CREATE TABLE IF NOT EXISTS raw.lake_datasets (
    dataset_id bigserial PRIMARY KEY,
    dataset_name text NOT NULL,
    source_name text NOT NULL,
    source_url text,
    source_revision text NOT NULL,
    license text,
    snapshot_date date,
    relative_path text NOT NULL,
    format text NOT NULL,
    compression text NOT NULL,
    row_count bigint NOT NULL,
    file_count bigint NOT NULL,
    byte_size bigint NOT NULL,
    min_timestamp_utc timestamptz,
    max_timestamp_utc timestamptz,
    min_timestamp_ns bigint,
    max_timestamp_ns bigint,
    schema_json jsonb NOT NULL,
    metadata jsonb NOT NULL DEFAULT '{}'::jsonb,
    imported_at timestamptz NOT NULL DEFAULT now(),
    status text NOT NULL,
    notes text,
    UNIQUE (dataset_name, source_revision)
);

CREATE TABLE IF NOT EXISTS raw.lake_files (
    file_id bigserial PRIMARY KEY,
    dataset_id bigint NOT NULL REFERENCES raw.lake_datasets (dataset_id) ON DELETE CASCADE,
    relative_path text NOT NULL,
    source_season text,
    observation_month text,
    sha256 text NOT NULL,
    byte_size bigint NOT NULL,
    row_count bigint NOT NULL,
    min_timestamp_utc timestamptz,
    max_timestamp_utc timestamptz,
    min_timestamp_ns bigint,
    max_timestamp_ns bigint,
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (dataset_id, relative_path)
);

CREATE INDEX IF NOT EXISTS lake_files_dataset_id_idx
    ON raw.lake_files (dataset_id);

COMMENT ON TABLE raw.lake_datasets IS
    'Versioned Parquet datasets. A source revision is immutable; a new upstream revision gets a new row and directory.';
COMMENT ON TABLE raw.lake_files IS
    'Parquet files belonging to a lake dataset, with checksums, row counts, and observation ranges.';
COMMENT ON COLUMN raw.lake_datasets.metadata IS
    'Provenance that is constant for the dataset, including source filenames and the timestamp-column audit.';
