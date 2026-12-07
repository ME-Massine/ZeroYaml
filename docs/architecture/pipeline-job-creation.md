# Pipeline Job Creation

A `Pipeline` is a decision; a Runner executes Jobs. Job creation is the
Control Plane seam that turns the first into the second (#23):

```text
PipelineInferrer ──> Pipeline ──> PipelineJobTranslator ──> PipelineJob list ──> PipelineJobCreationService ──> JobStore
     (#22)            (#21)        (domain, pure)          (Job + step link)       (application, idempotent)
```

Runner selection (#24) and `RunJob` dispatch are not part of this seam. The
created Jobs stay in `CREATED`. Queuing them, selecting a Runner, and
dispatching are done by [pipeline orchestration](./pipeline-orchestration.md)
(#30).

## Translation (domain)

`io.zeroyaml.controlplane.domain.pipeline.PipelineJobTranslator` builds one Job
per step and records no state:

| Job field | Source |
| --- | --- |
| `id` | Name-based UUID over the pipeline identity, step name, repository location and revision, working directory, command arguments, and prerequisite Job identities |
| `repository` | `Pipeline.source()`: repository location and commit revision, unchanged |
| `execution` | `PipelineStep.execution()`: command arguments and working directory, unchanged |
| `createdAt` | The caller's timestamp, shared by every Job of the call |
| `status` | `CREATED` |

Each Job is returned as a `PipelineJob`, which links it to its pipeline, its
step name, and its 1-based position. The Job model itself stays unaware of
pipelines. The link also carries the resolved prerequisite Job identities.

- **Order** is the order of `Pipeline.steps()`, never sorted or reordered. It
  does not depend on timestamps, which are equal within one call.
- **Validity** comes from the model's graph and field checks and the
  application's source and execution checks before translation.
- **Identity** is deterministic and covers the Job definition, so an identity
  always means one definition. Step names are unique within a pipeline, so the
  identities in one pipeline are distinct. The same step name in another
  pipeline, or the same step with another command, working directory, source,
  or prerequisite Job, gives another identity. Length prefixes keep argument boundaries
  (`make test` against `make`, `test`) from sharing an identity.

## Validation before recording

The model rejects invalid dependency graphs and reports malformed fields
during construction. Inference identifies the zero-based position of a step
that fails construction. A blank command argument also includes its argument
index, and a blank directory identifies `workingDirectory`.

Before translation, `PipelineJobCreationService.createJobs` checks the
source and every step. The source scheme must be `https`, `http`, or `file`.
An `http` or `https` URI must have a host. A `file` URI must have an empty
or `localhost` authority and an absolute path.
A trimmed revision must start with an ASCII letter or digit, contain only
ASCII letters, digits, or `._/-`, and be at most 255 characters. Commands must
have nonblank arguments without NUL characters. Working directories must be
repository-relative, contain no colon or NUL, and have no `..` path segment.
Both slash styles are checked. Source errors name the field, and errors in
this step check name the step and field, including the index of a rejected
argument.

Both checks run before recording Jobs or emitting acceptance events. The
worker logs a Job creation rejection at WARN with the delivery, repository
identity, revision, and field. A failure during inference is logged with the
delivery ID. Either outcome stops processing that push before dispatch, and
the retry scan continues with the remaining pushes and queued Jobs. The
Runner checks the local source root, resolves paths on its host, and
determines whether the image, executable, and checked-out files are available.

## Recording and idempotency (application)

`io.zeroyaml.controlplane.execution.PipelineJobCreationService.createJobs`
reads the run's recorded prerequisites, translates the pipeline, and records
each Job through `JobStore.recordIfAbsent`,
which atomically records it or returns the Job already recorded under its
identity. A migrated Job keeps its pre-V4 identity when its backfilled
prerequisites match the requested list. An unchanged inferred Maven plan
therefore reuses both Jobs after upgrading. The backfill makes a Job depend on
every Job recorded before it in its run, so in a run that already held several
plans, a migrated Job's prerequisites can differ from the plan's. A
redelivered push for such a run records new Jobs for those steps, and they run
again.

It returns a `PipelineJobCreation` with a `PipelineJobReference` for every
step's recorded Job, in order, and how many of them this call created. A
reference carries the pipeline identity, the step name and position, and the
Job identity, never the Job itself: the recorded Job is a mutable aggregate
owned by the `JobStore`, so callers read it through `JobStore.find` and change
it only through `JobStore.update`, which serializes changes per Job.

| Input | Result |
| --- | --- |
| First pipeline for a revision | Every Job recorded; `createdCount` equals the step count |
| Repeated webhook delivery or inference retry with an equal plan | Nothing recorded; the existing Jobs are returned as recorded, whatever state they reached |
| Concurrent calls with an equal plan | Each Job is recorded exactly once |
| Equal plan after an earlier call failed part-way | Only the missing Jobs are recorded |
| Same revision with a changed plan | A step reuses its Job when its execution and prerequisite Jobs match. Changes to either create a new Job for the step and its dependents. |
| Same revision with a plan that drops a step | The dropped step's Job stays recorded and untouched; it is not part of the result |

A changed plan for an already-processed revision typically follows a change of
inference rules. Earlier Jobs keep their lifecycle state and prerequisites,
including Jobs for steps the revised plan drops.

Each call writes one info log line with the pipeline identity and the created
and total counts. The repository location and revision are not logged: the
location may include credentials, and the pipeline identity is enough to
correlate the Jobs with the push that produced them.

## Limits

- The PostgreSQL `JobStore` added by #28 retains Jobs across Control Plane
  restarts. Redelivery finds the previously recorded identities and states.
- A changed plan for a revision runs next to the earlier plan's Jobs. Whether
  those must be stopped or superseded, and which plan wins, needs an explicit
  re-run decision that belongs to the Phase 3 pipeline lifecycle.
- A failure part-way through the steps leaves the Jobs recorded so far. A retry
  with the same plan records the rest; it does not roll back.
- The link from a Job back to its step is returned to the caller and stored
  with the Job in PostgreSQL. See [Job persistence](./job-persistence.md).
- Pipeline orchestration (#30) calls the service for every inferred pipeline of
  a verified push, then hands the Jobs to selection and dispatch.

## Out of scope

Runner selection, gRPC dispatch, Docker execution, scheduling steps on the
results of their dependencies (see
[dependency-aware scheduling](./execution-model.md#dependency-aware-scheduling)),
and pipeline visualization. The service records each step's dependencies with
its Job so that scheduling can read them back.
