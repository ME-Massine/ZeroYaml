-- A Job has one opaque bundle, attributed to its durable pipeline run.
CREATE TABLE job_artifact (
    job_id UUID PRIMARY KEY REFERENCES job(id) ON DELETE CASCADE,
    run_id BIGINT NOT NULL REFERENCES pipeline_run(id),
    size_bytes BIGINT NOT NULL CHECK (size_bytes >= 0),
    complete BOOLEAN NOT NULL,
    last_activity_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    expires_at TIMESTAMPTZ NOT NULL
);
CREATE INDEX job_artifact_expiry_idx ON job_artifact(expires_at);
