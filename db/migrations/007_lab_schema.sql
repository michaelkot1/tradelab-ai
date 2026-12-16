-- TradeLab research lab records. Additive only. NOT APPLIED: review before running
-- `python3 db/migrate.py`.
--
-- Creates a new schema, "lab", for strategies, specs, experiment runs, evaluations,
-- findings, and workflow events. Alters nothing in "raw", drops nothing, and
-- writes no rows. Every statement is IF NOT EXISTS, so re-running is safe.
--
-- What these tables hold: spec JSON and hashes, run status, metrics JSON,
-- artifact locations and checksums, gate results, tier results, human decisions.
-- What they never hold: result rows, model binaries, query parameter values, or
-- credentials. Artifacts live as files (local research outputs or a private
-- bucket, never the data lake). Query-level provenance stays in
-- raw.research_experiments and raw.research_steps; lab.model_runs links to it.
--
-- Historical research only: every table that records a mode has a CHECK for it.
-- That CHECK records scope. Authorization is decided in query.temporal.
--
-- Target: local TradeLab PostgreSQL "tradelab" on 127.0.0.1:55432 (PostgreSQL 18).

CREATE SCHEMA IF NOT EXISTS lab;

CREATE TABLE IF NOT EXISTS lab.strategies (
    strategy_id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    title text NOT NULL,
    stage text NOT NULL DEFAULT 'proposed',
    outcome text,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT lab_strategies_title_chk CHECK (length(btrim(title)) > 0),
    CONSTRAINT lab_strategies_stage_chk CHECK (
        stage IN ('proposed', 'feasibility', 'awaiting_approval', 'designing',
                  'experimenting', 'evaluated', 'validated', 'holdout_tested',
                  'simulated', 'closed')
    ),
    CONSTRAINT lab_strategies_outcome_chk CHECK (
        outcome IS NULL OR outcome IN ('approved', 'rejected', 'needs_more_work',
                                       'infeasible', 'inconclusive')
    )
);

CREATE TABLE IF NOT EXISTS lab.strategy_specs (
    strategy_spec_id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    strategy_id uuid NOT NULL REFERENCES lab.strategies (strategy_id),
    version integer NOT NULL DEFAULT 1,
    spec_hash text NOT NULL,
    spec jsonb NOT NULL,
    research_mode text NOT NULL DEFAULT 'historical',
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT lab_strategy_specs_hash_uniq UNIQUE (spec_hash),
    CONSTRAINT lab_strategy_specs_version_uniq UNIQUE (strategy_id, version),
    CONSTRAINT lab_strategy_specs_hash_chk CHECK (spec_hash ~ '^[0-9a-f]{64}$'),
    CONSTRAINT lab_strategy_specs_mode_chk CHECK (research_mode = 'historical')
);

CREATE TABLE IF NOT EXISTS lab.experiment_specs (
    experiment_spec_id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    strategy_spec_id uuid NOT NULL REFERENCES lab.strategy_specs (strategy_spec_id),
    spec_hash text NOT NULL,
    spec jsonb NOT NULL,
    trial_count integer NOT NULL,
    research_mode text NOT NULL DEFAULT 'historical',
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT lab_experiment_specs_hash_uniq UNIQUE (strategy_spec_id, spec_hash),
    CONSTRAINT lab_experiment_specs_hash_chk CHECK (spec_hash ~ '^[0-9a-f]{64}$'),
    CONSTRAINT lab_experiment_specs_trials_chk CHECK (trial_count >= 1),
    CONSTRAINT lab_experiment_specs_mode_chk CHECK (research_mode = 'historical')
);

CREATE TABLE IF NOT EXISTS lab.model_runs (
    run_id uuid PRIMARY KEY,
    experiment_spec_id uuid NOT NULL REFERENCES lab.experiment_specs (experiment_spec_id),
    run_hash text NOT NULL,
    research_experiment_id uuid REFERENCES raw.research_experiments (experiment_id),
    status text NOT NULL DEFAULT 'running',
    metrics jsonb NOT NULL DEFAULT '{}'::jsonb,
    trial_count integer NOT NULL,
    artifact_root text,
    artifact_manifest jsonb NOT NULL DEFAULT '[]'::jsonb,
    error_class text,
    error_message text,
    started_at timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz,
    CONSTRAINT lab_model_runs_status_chk CHECK (
        status IN ('running', 'completed', 'gate_failed', 'failed')
    ),
    CONSTRAINT lab_model_runs_hash_chk CHECK (run_hash ~ '^[0-9a-f]{64}$'),
    CONSTRAINT lab_model_runs_finished_chk CHECK (finished_at IS NULL OR finished_at >= started_at)
);

-- One completed run per spec pair. A rerun of the same specs reuses it.
CREATE UNIQUE INDEX IF NOT EXISTS lab_model_runs_completed_uniq
    ON lab.model_runs (run_hash) WHERE status = 'completed';
CREATE INDEX IF NOT EXISTS lab_model_runs_spec_idx
    ON lab.model_runs (experiment_spec_id, started_at DESC);

CREATE TABLE IF NOT EXISTS lab.evaluations (
    evaluation_id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    run_id uuid NOT NULL UNIQUE REFERENCES lab.model_runs (run_id),
    gate_results jsonb NOT NULL DEFAULT '[]'::jsonb,
    gates_passed boolean NOT NULL,
    tier_results jsonb NOT NULL DEFAULT '{}'::jsonb,
    report_ref text,
    human_decision text NOT NULL DEFAULT 'pending',
    decided_by text,
    decided_at timestamptz,
    decision_note text,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT lab_evaluations_decision_chk CHECK (
        human_decision IN ('pending', 'approved', 'rejected', 'needs_more_work')
    ),
    CONSTRAINT lab_evaluations_decided_chk CHECK (
        human_decision = 'pending' OR (decided_by IS NOT NULL AND decided_at IS NOT NULL)
    )
);

CREATE TABLE IF NOT EXISTS lab.findings (
    finding_id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    strategy_id uuid NOT NULL REFERENCES lab.strategies (strategy_id),
    outcome text NOT NULL,
    lesson text NOT NULL,
    tags text[] NOT NULL DEFAULT '{}',
    run_ids uuid[] NOT NULL DEFAULT '{}',
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT lab_findings_outcome_chk CHECK (
        outcome IN ('approved', 'rejected', 'needs_more_work', 'infeasible', 'inconclusive')
    ),
    CONSTRAINT lab_findings_lesson_chk CHECK (length(btrim(lesson)) > 0)
);

CREATE TABLE IF NOT EXISTS lab.stage_transitions (
    transition_id bigserial PRIMARY KEY,
    strategy_id uuid NOT NULL REFERENCES lab.strategies (strategy_id),
    from_stage text,
    to_stage text NOT NULL,
    actor text NOT NULL,
    reason text,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS lab_stage_transitions_strategy_idx
    ON lab.stage_transitions (strategy_id, created_at);

CREATE TABLE IF NOT EXISTS lab.run_events (
    event_id bigserial PRIMARY KEY,
    strategy_id uuid REFERENCES lab.strategies (strategy_id),
    run_id uuid REFERENCES lab.model_runs (run_id),
    event_type text NOT NULL,
    payload jsonb NOT NULL DEFAULT '{}'::jsonb,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT lab_run_events_type_chk CHECK (length(btrim(event_type)) > 0)
);

CREATE INDEX IF NOT EXISTS lab_run_events_run_idx ON lab.run_events (run_id, event_id);

COMMENT ON SCHEMA lab IS
  'TradeLab research lab records. Specs, runs, evaluations, findings, and events. No result rows, model binaries, or credentials.';
COMMENT ON TABLE lab.model_runs IS
  'One pipeline run. artifact_manifest lists file paths with SHA-256. research_experiment_id links to query-level provenance in raw.research_steps.';
COMMENT ON COLUMN lab.evaluations.human_decision IS
  'Performance pass or fail is a person''s decision. The pipeline applies only correctness gates (leakage, holdout isolation).';
COMMENT ON TABLE lab.evaluations IS
  'Correctness gate results, per-tier bet results, and the human decision for one run.';
