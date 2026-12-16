-- Persistent research provenance. Additive only.
-- Creates raw.research_experiments and raw.research_steps. Alters nothing that
-- exists, drops nothing, and writes no rows. Supersedes the single-table
-- raw.research_provenance proposal in docs/research/research_access_layer.md
-- (that table was never created).
--
-- What these tables hold: identifiers, the objective, SQL text and its SHA-256,
-- parameter NAMES and TYPES only, dataset names, source/curated revisions, the
-- crosswalk audit id, prediction cutoff, validation JSON, execution status,
-- runtime, row counts, scrubbed warnings and exceptions, and REFERENCES to
-- output files (local path or object URI) with checksum, size, and row count.
-- What they never hold: query result rows, bound parameter values, credentials,
-- tokens, or the output data itself. Outputs live in Parquet.
--
-- Authorization boundary: experiments are historical only. The CHECK below is
-- not what authorizes research (query.temporal does). It stops this table from
-- ever recording a pregame or live experiment as if it had run. A rejected
-- pregame/live attempt is recorded on a STEP (execution_status = 'rejected').
--
-- Re-running this file is safe: every statement is IF NOT EXISTS.
-- Target: local TradeLab PostgreSQL "tradelab" on 127.0.0.1:55432 (PostgreSQL 18).
-- gen_random_uuid() is built in since PostgreSQL 13.

CREATE SCHEMA IF NOT EXISTS raw;

CREATE TABLE IF NOT EXISTS raw.research_experiments (
    experiment_id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    agent_id text NOT NULL,
    objective text NOT NULL,
    hypothesis text,
    status text NOT NULL DEFAULT 'running',
    research_mode text NOT NULL DEFAULT 'historical',
    prediction_cutoff_time timestamptz,
    crosswalk_audit_id text,
    tags text[] NOT NULL DEFAULT '{}',
    metadata jsonb NOT NULL DEFAULT '{}'::jsonb,
    started_at timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz,
    notes text,
    CONSTRAINT research_experiments_status_chk CHECK (
        status IN ('running', 'completed', 'failed', 'incomplete', 'abandoned')
    ),
    CONSTRAINT research_experiments_mode_chk CHECK (research_mode = 'historical'),
    CONSTRAINT research_experiments_agent_chk CHECK (length(btrim(agent_id)) > 0),
    CONSTRAINT research_experiments_objective_chk CHECK (length(btrim(objective)) > 0),
    CONSTRAINT research_experiments_finished_chk CHECK (
        finished_at IS NULL OR finished_at >= started_at
    )
);

CREATE INDEX IF NOT EXISTS research_experiments_agent_idx
    ON raw.research_experiments (agent_id, started_at DESC);

CREATE INDEX IF NOT EXISTS research_experiments_status_idx
    ON raw.research_experiments (status);

COMMENT ON TABLE raw.research_experiments IS
  'One research run by one agent or researcher. Historical research only. Holds the objective and status, never result rows or credentials.';

CREATE TABLE IF NOT EXISTS raw.research_steps (
    step_id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    experiment_id uuid NOT NULL
        REFERENCES raw.research_experiments (experiment_id),
    step_index integer NOT NULL,
    parent_step_id uuid
        REFERENCES raw.research_steps (step_id),
    step_type text NOT NULL,
    execution_status text NOT NULL,
    sql_text text,
    transformation_ref text,
    sql_sha256 text,
    parameter_manifest jsonb NOT NULL DEFAULT '[]'::jsonb,
    dataset_names text[] NOT NULL DEFAULT '{}',
    source_revisions jsonb NOT NULL DEFAULT '{}'::jsonb,
    curated_revisions jsonb NOT NULL DEFAULT '{}'::jsonb,
    crosswalk_revision text,
    prediction_cutoff_time timestamptz,
    research_mode_requested text,
    validation_results jsonb NOT NULL DEFAULT '{}'::jsonb,
    temporal_eligibility jsonb NOT NULL DEFAULT '{}'::jsonb,
    runtime_seconds double precision,
    row_count bigint,
    truncated boolean,
    warnings jsonb NOT NULL DEFAULT '[]'::jsonb,
    error_class text,
    error_message text,
    output_ref text,
    output_format text,
    output_sha256 text,
    output_size_bytes bigint,
    output_row_count bigint,
    result_fingerprint_sha256 text,
    started_at timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz,
    CONSTRAINT research_steps_order_uniq UNIQUE (experiment_id, step_index),
    CONSTRAINT research_steps_type_chk CHECK (
        step_type IN ('query', 'transformation', 'evaluation', 'other')
    ),
    CONSTRAINT research_steps_status_chk CHECK (
        execution_status IN ('succeeded', 'failed', 'rejected', 'incomplete')
    ),
    CONSTRAINT research_steps_mode_chk CHECK (
        research_mode_requested IS NULL
        OR research_mode_requested IN ('historical', 'pregame', 'live')
    ),
    CONSTRAINT research_steps_hash_chk CHECK (
        sql_sha256 IS NULL OR sql_sha256 ~ '^[0-9a-f]{64}$'
    ),
    CONSTRAINT research_steps_output_hash_chk CHECK (
        output_sha256 IS NULL OR output_sha256 ~ '^[0-9a-f]{64}$'
    ),
    CONSTRAINT research_steps_fingerprint_chk CHECK (
        result_fingerprint_sha256 IS NULL OR result_fingerprint_sha256 ~ '^[0-9a-f]{64}$'
    ),
    CONSTRAINT research_steps_index_chk CHECK (step_index >= 1),
    CONSTRAINT research_steps_counts_chk CHECK (
        (row_count IS NULL OR row_count >= 0)
        AND (output_row_count IS NULL OR output_row_count >= 0)
        AND (output_size_bytes IS NULL OR output_size_bytes >= 0)
    ),
    CONSTRAINT research_steps_sql_or_ref_chk CHECK (
        step_type <> 'query' OR sql_text IS NOT NULL
    )
);

CREATE INDEX IF NOT EXISTS research_steps_experiment_idx
    ON raw.research_steps (experiment_id, step_index);

CREATE INDEX IF NOT EXISTS research_steps_sql_sha256_idx
    ON raw.research_steps (sql_sha256);

CREATE INDEX IF NOT EXISTS research_steps_dataset_names_idx
    ON raw.research_steps USING gin (dataset_names);

CREATE INDEX IF NOT EXISTS research_steps_parent_idx
    ON raw.research_steps (parent_step_id)
    WHERE parent_step_id IS NOT NULL;

COMMENT ON TABLE raw.research_steps IS
  'One recorded step of an experiment, including failed and rejected ones. parameter_manifest lists parameter position and type only, never values. Output rows live in Parquet. output_ref is a local path or object URI.';

COMMENT ON COLUMN raw.research_steps.parameter_manifest IS
  'Array of {position, type}. Bound values are never stored.';

COMMENT ON COLUMN raw.research_steps.result_fingerprint_sha256 IS
  'SHA-256 over the canonical serialization of the returned rows in returned order. Compare this to confirm a re-run produced the same result.';
