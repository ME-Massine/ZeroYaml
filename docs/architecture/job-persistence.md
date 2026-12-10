# Job and pipeline run persistence

Issue #28 makes PostgreSQL the Control Plane's authoritative Job store. Flyway
`V2__create_pipeline_run_and_job.sql` adds a `pipeline_run` row for a pipeline
identity and repository revision, plus one `job` row for each executable step.
Jobs created outside a pipeline can also be recorded; their pipeline link is
empty until a matching step is recorded.

`PipelineJobCreationService` still derives stable Job identities and uses
`recordIfAbsent`. The database unique keys make redelivery idempotent across
Control Plane restarts. A changed plan for the same revision can add new Jobs;
earlier Jobs retain their definition and lifecycle state, as specified by issue
#23. When unchanged steps move, their stored positions follow the latest
recorded request for each step. The run row groups these Jobs and does not
claim a separate pipeline outcome. Pipeline orchestration (#30) dispatches the steps
in dependency order; see [Pipeline orchestration](./pipeline-orchestration.md). The later pipeline lifecycle work decides how to resolve superseded or
stopped plans.

`JdbcJobStore.update` locks one Job row with `SELECT ... FOR UPDATE` and applies
the core `Job` transition rules inside the same transaction. A rejected change
or thrown callback rolls back. Runner status reports still pass through
`JobExecutionStatusRecorder`, which reconciles duplicate, late, and conflicting
reports before a change is committed. PostgreSQL retains creation, queue,
start, and completion times, the assigned Runner process, and structured
failure code, message, and optional exit code. `V3__allow_job_assignment_before_start.sql`
lets a queued or cancelled Job keep the assignment recorded at dispatch. A start
time still requires an assignment, a Runner ID still requires an instance ID,
and a `CREATED` Job still has none. Timestamp values are truncated
to PostgreSQL microsecond precision when written.

`JobStore.find` looks up a Job by identity. `findByPipeline` requires both the
pipeline identity and repository revision so separate runs cannot mix. Along
with `findByRepository` and `findBySource`, it returns ordered step references
for the first end-to-end scenario; each reference resolves to its current Job
through `find`. These are application queries, not HTTP endpoints. Command arguments
are stored as JSON; logs and command output are not stored in these tables.
Repository locations with URI user info, query, or fragment are refused before
storage because they can carry credentials. The first scenario uses a plain
repository URL.

The migration is additive and does not change `repository_connection`. A
rollback to application code that predates issue #28 leaves the new tables
unused; dropping them would discard run history, so any schema rollback needs
an explicit export or retention decision first. PostgreSQL remains the only
required state service for this feature; Redis and Kafka are not involved.

`V4__add_step_dependencies_and_skipped_jobs.sql` (#170) adds
`step_dependencies`, a JSON array of Job identities (UUID strings), to every
pipeline Job, and a null value to every Job outside a pipeline. Each identity is
the Job that the same plan created for a step depended on, so Jobs of different
plans for one step name never satisfy or block each other.
`findPipelineStepStatuses` returns the dependencies with each step's status and
whether the Job is assigned to a Runner, so dependency-aware scheduling decides
from the database alone after a restart. A Job keeps the prerequisites set
when it was first linked. A revised plan with different prerequisites gets a
different Job identity, and the same change propagates to its dependents. The
migration backfills existing pipeline Jobs so each one depends on exactly the
Jobs recorded before it in its run, in `(step_position, id)` order, including
an earlier Job with the same step name; that is the strict order those runs
were executed in. It also
allows the `SKIPPED` status: a skipped Job has a completion time but no queue
time, start time, Runner assignment, or failure.

Stop every Control Plane instance that predates V4 before applying it. The
previous version inserts pipeline Jobs without `step_dependencies`, which the
new constraint refuses, so it cannot record a push once V4 is applied.

V4 marks backfilled Jobs as legacy so a replay in the same strict order
can reuse the original identities and immutable prerequisites, including
predecessors from older plans. Existing queued Jobs therefore continue under
the ordering they had before upgrade; the replay neither clears their stored
prerequisites nor creates a second copy that can bypass them. A plan moves to
dependency-sensitive identities once its execution or strict order no longer
matches the corresponding legacy prefix. V3 did not store plan-specific
dependency graphs, so they are not reconstructed from historical rows.

### Roll back V4

1. Before upgrading, stop the Control Plane and take a consistent PostgreSQL
   backup of the complete V3 database, including `flyway_schema_history`.
2. To roll back, stop all V4 Control Plane instances and retain a separate
   backup of the current database for recovery of writes made since the V3
   backup. Restore the V3 backup into an empty database, including the schema,
   data, and Flyway history from the same snapshot.
3. Verify the restored history ends at successful version `3` and contains
   no V4 entry. Verify that `job.step_dependencies` is absent and that the
   V3 Job constraints were restored. Point the V3 Control Plane at the
   restored database and start it.
4. For a subsequent upgrade, stop V3 and start the V4 release against the
   restored database. Flyway applies V4 because it is absent from history.

The restored database contains writes through the pre-upgrade backup. Recovery
of later writes from the retained backup requires a separate reconciliation.

## V5 run lifecycle

V5 stores run status, stop reason, final failure code, and completion time.
Dispatch attempt count, deadline, next eligible retry time, and confirmation
are stored alongside the Job. The Control Plane records all steps of a plan in
one transaction and uses the run row to serialize stop requests and dispatch
claims. It derives states for existing runs from the stored Jobs as the scanner
visits them. Older active assignments have no Control Plane execution deadline
on the Runner.

Roll out the Runner first, drain existing work where practical, and back up the
V4 database, including Flyway history, before running the V5 Control Plane. To
roll back, stop the V5 Control Plane and restore the V4 backup into an empty
database. Reconcile writes made after that backup before routing traffic to the
restored service.


## V6 historical outcomes and cancellation cooldown

V6 backfills terminal run status and completion timestamps from terminal Jobs.
Runs containing live Jobs remain open. It also adds a per-Job cancellation
signal timestamp used for an atomic 30-second cooldown. This upgrade preserves
the V5 checksum. Before upgrading, back up the database and drain pre-upgrade
live work where possible. To roll back, stop the Control Plane and restore its
pre-upgrade database backup, including Flyway history, then reconcile later writes.
