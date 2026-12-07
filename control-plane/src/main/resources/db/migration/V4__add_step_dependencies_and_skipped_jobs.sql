-- Dependency-aware scheduling (#170) decides which Jobs of a run may start from
-- the recorded state alone, including after a Control Plane restart, so each
-- pipeline Job stores the identities of the Jobs it depends on, as a JSON array
-- of UUID strings. A dependency names the Job that the same plan created for
-- the step depended on, never a step name: a run can hold Jobs of several plans
-- for one step name, and a name would make them wait for each other. It also
-- records a Job that never ran because a dependency ended without success as
-- SKIPPED.
ALTER TABLE job ADD COLUMN step_dependencies JSONB;
ALTER TABLE job ADD COLUMN legacy_step_order BOOLEAN NOT NULL DEFAULT false;

-- Runs recorded before this migration were executed strictly in order: a Job
-- started only after every Job recorded before it in its run, in
-- (step_position, id) order, succeeded. That includes an earlier Job with the
-- same step name, for example from an earlier plan. Each existing Job therefore
-- depends on exactly those predecessor Jobs, which keeps the order those runs
-- were promised. A Job recorded first depends on nothing.
UPDATE job
SET legacy_step_order = true,
    step_dependencies = COALESCE((
    SELECT jsonb_agg(other.id::text ORDER BY other.step_position, other.id)
    FROM job other
    WHERE other.pipeline_run_id = job.pipeline_run_id
      AND (other.step_position, other.id) < (job.step_position, job.id)
), '[]'::jsonb)
WHERE pipeline_run_id IS NOT NULL;

-- A pipeline Job always has a dependency list, possibly empty; a Job outside a
-- pipeline has none.
ALTER TABLE job ADD CONSTRAINT job_step_dependencies_check CHECK (
    (pipeline_run_id IS NULL) = (step_dependencies IS NULL)
    AND (step_dependencies IS NULL OR jsonb_typeof(step_dependencies) = 'array')
);

ALTER TABLE job DROP CONSTRAINT job_status_check;
ALTER TABLE job ADD CONSTRAINT job_status_check CHECK (
    status IN ('CREATED', 'QUEUED', 'RUNNING', 'SUCCEEDED', 'FAILED', 'CANCELLED', 'SKIPPED')
);

-- A skipped Job was never queued or started; only its completion is recorded.
ALTER TABLE job DROP CONSTRAINT job_lifecycle_check;
ALTER TABLE job ADD CONSTRAINT job_lifecycle_check CHECK (
    (status = 'CREATED' AND queued_at IS NULL AND started_at IS NULL AND completed_at IS NULL)
    OR (status = 'QUEUED' AND queued_at IS NOT NULL AND started_at IS NULL AND completed_at IS NULL)
    OR (status = 'RUNNING' AND queued_at IS NOT NULL AND started_at IS NOT NULL AND completed_at IS NULL)
    OR (status IN ('SUCCEEDED', 'FAILED') AND queued_at IS NOT NULL AND started_at IS NOT NULL AND completed_at IS NOT NULL)
    OR (status = 'CANCELLED' AND completed_at IS NOT NULL)
    OR (status = 'SKIPPED' AND queued_at IS NULL AND started_at IS NULL AND completed_at IS NOT NULL)
);

-- A skipped Job was never dispatched, so, like a created Job, it has no Runner.
ALTER TABLE job DROP CONSTRAINT job_assignment_check;
ALTER TABLE job ADD CONSTRAINT job_assignment_check CHECK (
    (runner_id IS NULL) = (runner_instance_id IS NULL)
    AND (started_at IS NULL OR runner_id IS NOT NULL)
    AND (status NOT IN ('CREATED', 'SKIPPED') OR runner_id IS NULL)
);

-- Rollback: restore the pre-V4 database backup, including flyway_schema_history,
-- before starting the V3 application. See docs/architecture/job-persistence.md.
-- job_failure_check is unchanged: a SKIPPED Job, like every state other than
-- SUCCEEDED and FAILED, has no failure or exit code.
