CREATE SCHEMA IF NOT EXISTS audit;

CREATE TABLE IF NOT EXISTS audit.data_quality_run (
    run_id        BIGSERIAL PRIMARY KEY,
    pipeline_name TEXT NOT NULL,
    started_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    ended_at      TIMESTAMPTZ,
    status        TEXT NOT NULL DEFAULT 'RUNNING',
    notes         TEXT
);

CREATE TABLE IF NOT EXISTS audit.data_quality_check_results (
    check_result_id BIGSERIAL PRIMARY KEY,
    run_id          BIGINT REFERENCES audit.data_quality_run(run_id),
    check_name      TEXT NOT NULL,
    layer_name      TEXT NOT NULL,
    table_name      TEXT NOT NULL,
    metric_name     TEXT NOT NULL,
    metric_value    NUMERIC,
    threshold_value NUMERIC,
    status          TEXT NOT NULL,
    details         TEXT,
    checked_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_dq_results_run
    ON audit.data_quality_check_results (run_id);

CREATE INDEX IF NOT EXISTS idx_dq_results_status
    ON audit.data_quality_check_results (status);

CREATE TABLE IF NOT EXISTS audit.rejected_records (
    rejected_id      BIGSERIAL PRIMARY KEY,
    rejected_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    source_layer     TEXT NOT NULL,
    source_table     TEXT NOT NULL,
    source_record_id TEXT,
    reason           TEXT NOT NULL,
    raw_payload      JSONB
);

CREATE TABLE IF NOT EXISTS audit.mlops_monitoring (
    monitoring_id   BIGSERIAL PRIMARY KEY,
    checked_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    pipeline_name   TEXT NOT NULL,
    metric_name     TEXT NOT NULL,
    metric_value    NUMERIC(18,6),
    threshold_value NUMERIC(18,6),
    status          TEXT NOT NULL,
    recommendation  TEXT
);
