ALTER TABLE pipeline_run
    ADD COLUMN trigger_type VARCHAR(32) NOT NULL DEFAULT 'UNKNOWN',
    ADD CONSTRAINT pipeline_run_trigger_type_check CHECK (trigger_type IN ('UNKNOWN', 'GITHUB_PUSH'));
