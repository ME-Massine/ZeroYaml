ALTER TABLE pipeline_run
    ADD COLUMN status VARCHAR(16) NOT NULL DEFAULT 'PENDING',
    ADD COLUMN stop_reason VARCHAR(32),
    ADD COLUMN failure_code TEXT,
    ADD COLUMN completed_at TIMESTAMPTZ,
    ADD CONSTRAINT pipeline_run_status_check CHECK (status IN ('PENDING', 'RUNNING', 'SUCCEEDED', 'FAILED', 'CANCELLED')),
    ADD CONSTRAINT pipeline_run_stop_reason_check CHECK (stop_reason IN ('USER_CANCELLED', 'RUN_TIMEOUT')),
    ADD CONSTRAINT pipeline_run_completion_check CHECK (
        (completed_at IS NOT NULL) = (status IN ('SUCCEEDED', 'FAILED', 'CANCELLED'))
    );

CREATE INDEX pipeline_run_open_idx ON pipeline_run (id) WHERE completed_at IS NULL;

ALTER TABLE job
    ADD COLUMN dispatch_attempts INTEGER NOT NULL DEFAULT 0 CHECK (dispatch_attempts >= 0),
    ADD COLUMN execution_deadline TIMESTAMPTZ,
    ADD COLUMN dispatch_retry_at TIMESTAMPTZ,
    ADD COLUMN dispatch_failure_code TEXT,
    ADD COLUMN dispatch_confirmed BOOLEAN NOT NULL DEFAULT FALSE;
