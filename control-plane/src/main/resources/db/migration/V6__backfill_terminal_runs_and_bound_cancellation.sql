-- Close historical runs before the periodic scanner can time out their old Jobs.
WITH outcomes AS (
    SELECT pipeline_run_id,
           CASE WHEN bool_and(status = 'SUCCEEDED') THEN 'SUCCEEDED'
                WHEN bool_or(status = 'FAILED') THEN 'FAILED'
                ELSE 'CANCELLED' END AS status,
           max(completed_at) AS completed_at,
           (array_agg(failure_code ORDER BY step_position) FILTER (WHERE status = 'FAILED'))[1] AS failure_code
    FROM job
    WHERE pipeline_run_id IS NOT NULL
    GROUP BY pipeline_run_id
    HAVING bool_and(status IN ('SUCCEEDED', 'FAILED', 'CANCELLED', 'SKIPPED'))
)
UPDATE pipeline_run r
SET status = o.status, completed_at = o.completed_at,
    failure_code = CASE WHEN o.status = 'FAILED' THEN o.failure_code
                        WHEN o.status = 'CANCELLED' THEN 'STEP_CANCELLED' ELSE NULL END
FROM outcomes o
WHERE r.id = o.pipeline_run_id AND r.completed_at IS NULL AND r.stop_reason IS NULL;

ALTER TABLE job ADD COLUMN cancellation_signalled_at TIMESTAMPTZ;
