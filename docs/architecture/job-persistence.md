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
from the database alone after a restart. Like the step position, the
dependencies of a Job follow the latest recorded request for its step. The
migration backfills existing pipeline Jobs so each one depends on exactly the
Jobs recorded before it in its run, in `(step_position, id)` order, including
an earlier Job with the same step name; that is the strict order those runs
were executed in. It also
allows the `SKIPPED` status: a skipped Job has a completion time but no queue
time, start time, Runner assignment, or failure. Rolling back requires changing
`SKIPPED` rows to `CANCELLED` and dropping `step_dependencies` before restoring
the V3 constraints.

Stop every Control Plane instance that predates V4 before applying it. The
previous version inserts pipeline Jobs without `step_dependencies`, which the
new constraint refuses, so it cannot record a push once V4 is applied.
