BEGIN;

CREATE TABLE IF NOT EXISTS ops.input_file (
    source_kind text NOT NULL,
    source_hash text NOT NULL CHECK (length(source_hash) = 64),
    source_month date,
    source_url text NOT NULL,
    byte_count bigint NOT NULL CHECK (byte_count >= 0),
    row_count bigint,
    manifest_path text NOT NULL,
    recorded_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (source_kind, source_hash)
);

CREATE TABLE IF NOT EXISTS ops.pipeline_run (
    run_id uuid PRIMARY KEY,
    source_month date NOT NULL,
    build_id text NOT NULL,
    status text NOT NULL
        CHECK (status IN ('running', 'failed', 'published', 'waiting_source')),
    raw_rows bigint,
    accepted_rows bigint,
    quarantined_rows bigint,
    started_at timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz,
    error_message text
);

CREATE INDEX IF NOT EXISTS pipeline_run_month_idx
    ON ops.pipeline_run (source_month, started_at DESC);

CREATE TABLE IF NOT EXISTS ops.quality_result (
    run_id uuid NOT NULL REFERENCES ops.pipeline_run(run_id),
    check_name text NOT NULL,
    passed boolean NOT NULL,
    expected_value text,
    actual_value text,
    checked_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, check_name)
);

CREATE TABLE IF NOT EXISTS ops.published_month (
    source_month date PRIMARY KEY,
    run_id uuid NOT NULL REFERENCES ops.pipeline_run(run_id),
    trip_build_id text NOT NULL,
    weather_build_id text NOT NULL,
    trip_source_hash text NOT NULL,
    weather_source_hash text NOT NULL,
    accepted_rows bigint NOT NULL,
    quarantined_rows bigint NOT NULL,
    signed_total_amount numeric(20,2),
    published_at timestamptz NOT NULL DEFAULT now()
);

INSERT INTO ops.schema_migration (version)
VALUES ('003_operations')
ON CONFLICT (version) DO NOTHING;

COMMIT;
