CREATE TABLE github_check_run (
    id UUID PRIMARY KEY,
    owner VARCHAR(39) NOT NULL,
    repository VARCHAR(100) NOT NULL,
    revision VARCHAR(64) NOT NULL,
    delivery_id VARCHAR(64) NOT NULL,
    pipeline_id UUID,
    repository_location TEXT,
    preflight_outcome VARCHAR(32),
    remote_id BIGINT,
    published_state VARCHAR(32),
    settled BOOLEAN NOT NULL DEFAULT FALSE,
    publication_failures INTEGER NOT NULL DEFAULT 0,
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (owner, repository, revision, delivery_id)
);

CREATE INDEX github_check_run_unsettled_idx ON github_check_run (next_attempt_at, id) WHERE NOT settled AND publication_failures < 8;
