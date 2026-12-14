-- Charges outlive job rows and survive append transaction failures until reconciliation.
CREATE TABLE job_artifact_disk_charge (
    job_id UUID PRIMARY KEY,
    size_bytes BIGINT NOT NULL CHECK (size_bytes > 0)
);

CREATE TABLE job_artifact_disk_quota (
    singleton BOOLEAN PRIMARY KEY CHECK (singleton),
    initialized BOOLEAN NOT NULL,
    used_bytes BIGINT NOT NULL CHECK (used_bytes >= 0),
    unmanaged_bytes BIGINT NOT NULL CHECK (unmanaged_bytes BETWEEN 0 AND used_bytes)
);
INSERT INTO job_artifact_disk_quota VALUES (TRUE, FALSE, 0, 0);
