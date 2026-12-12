# Pipeline Orchestration

Pipeline orchestration joins the Phase 2 building blocks into the first
end-to-end scenario (#30). A verified GitHub push for a connected repository
becomes an inferred pipeline. Its steps become Jobs, and each Job is dispatched
to a healthy Runner once the steps it depends on succeeded (#170). The Runner executes the Job in Docker and reports
status and logs back.

```text
POST /webhooks/github ──> NormalizingGitHubWebhookDeliveryHandler ──> RepositoryPushEventHandler
   (#16, #17)                 (#20, RepositoryPushEvent)                  (PipelineOrchestrator)
                                                                               │ worker thread
   RepositoryConnectionLookup ──> RepositorySource ──> PipelineInferrer ──> PipelineJobCreationService
          (#18, #19)              (Git Trees API)          (#22)                   (#23, #28)
                                                                               │
                                     PipelineProgression ──> RunnerSelector ──> RunnerClient.dispatchJob
                                                                  (#24)             (RunJob, #13)
   ReportJobStatus (#27) ──> JobExecutionStatusRecorder ──> JobCompletionListener ──> next step
```

The Control Plane decides which pipeline runs, where each step runs, and when
each step starts. The Runner executes only the Job it is given.

The code lives in `io.zeroyaml.controlplane.orchestration`. The GitHub listing
lives in `io.zeroyaml.controlplane.github.repository`.

## Push handling

`NormalizingGitHubWebhookDeliveryHandler` hands every normalized branch push to
`RepositoryPushEventHandler`. Tag pushes and branch deletions are normalized
away before that point. `PipelineOrchestrator` queues the push and returns at
once, so the webhook answers `202 Accepted` without waiting for GitHub or the
Runner.

The push is then processed on the orchestrator's worker thread:

1. The repository connection is looked up. A push for a repository that is not
   connected, or whose connection does not accept events, is logged and
   ignored. Every branch of an accepted repository is processed; the default
   branch is not a filter.
2. The commit's root file listing is read through the `RepositorySource`.
3. `PipelineInferrer` maps the listing to a pipeline. An unsupported or
   ambiguous repository is logged and records no Job. A failure constructing
   the inferred plan ends processing of that push and is logged with its
   delivery ID.
4. `PipelineJobCreationService` validates the source and every step before
   recording one Job per step. HTTP and HTTPS source URLs must have a host.
   If validation rejects the plan, the worker logs a warning with the delivery
   ID, repository, revision, and field, then ends processing of that push. A
   redelivered valid push records nothing new, because Job creation is
   idempotent.
5. `PipelineProgression` dispatches every step that is ready after Job
   creation succeeds.

## Repository listing

`GitHubRepositorySource` calls the GitHub Git Trees API without recursion:

```text
GET {api-base-url}/repos/{owner}/{name}/git/trees/{commit-sha}
Accept: application/vnd.github+json
X-GitHub-Api-Version: 2022-11-28
Authorization: Bearer <token>        (only when a token is configured)
```

Only `blob` entries are used, because inference reads root files only.
Directories and submodules are skipped. The listing is refused, and no Job is
recorded, when any of the following happens:

- the API answers anything other than `200`;
- the tree is marked `truncated`;
- the body is not a JSON tree or contains an unsafe path;
- the body exceeds `max-tree-response-size`;
- the whole exchange takes longer than `api-timeout`.

Redirects are not followed. Failure messages name the status and the setting to
fix. They never include the response body or the token.

The Runner does not use the API. It checks the source out from the location that
`location-template` produces. The template is recorded in the Job's
`RepositoryReference`.

| Setting | Environment variable | Default | Rule |
| --- | --- | --- | --- |
| `zeroyaml.github.repository.api-base-url` | `ZEROYAML_GITHUB_API_BASE_URL` | `https://api.github.com` | `https`; `http` only for `localhost`, `127.0.0.1`, or `[::1]`; no user info, query, or fragment. |
| `zeroyaml.github.repository.api-token` | `ZEROYAML_GITHUB_API_TOKEN` | none | Optional read-only token for private repositories. Never stored in a tracked file. |
| `zeroyaml.github.repository.api-timeout` | - | `10s` | Greater than zero, at most `1m`. |
| `zeroyaml.github.repository.max-tree-response-size` | - | `1MB` | Greater than zero, at most `32MB`. |
| `zeroyaml.github.repository.location-template` | `ZEROYAML_GITHUB_REPOSITORY_LOCATION_TEMPLATE` | `https://github.com/{owner}/{name}.git` | Must contain `{owner}` and `{name}`; must produce an absolute `https`, `http`, or `file` URI without user info, query, or fragment. Plain HTTP is allowed only for loopback hosts. |

The Control Plane refuses to start when a setting breaks its rule. A local run
can point the template at a directory the Runner serves. For example,
`file:///srv/zeroyaml/sources/{owner}/{name}` works when
`ZEROYAML_RUNNER_LOCAL_SOURCE_ROOT` is `/srv/zeroyaml/sources`.

## Step progression

`PipelineProgression` reconciles a pipeline against its recorded Jobs and
dependencies instead of remembering what it did. It reads every step's status
and dependencies, computes the
[dependency-aware schedule](./execution-model.md#dependency-aware-scheduling),
and acts on each decision:

| Decision | Action |
| --- | --- |
| `Skip` | Record the Job as `SKIPPED` and log the dependencies that did not succeed. |
| `Withdraw` | Record the queued, unassigned Job as `CANCELLED` and log the dependencies that did not succeed. |
| `Ready` | Dispatch the step. |
| `Dispatched` | Nothing; the dispatch outcome is still open. |
| `Blocked` | Nothing; the completion of a pending dependency runs progression again. |
| `Running` or `Settled` | Nothing. |

Skips and withdrawals are recorded first and dispatches follow, both in step
order. A queued Job without an assignment is decided from its recorded
dependencies like a created one, including prerequisites backfilled for a V3
Job that was already queued. Every ready step is dispatched in the
same call until the Runner is unavailable, so steps that do not depend on each other run in parallel when Runner
capacity allows. When a dispatch is abandoned, its Job is cancelled and the
schedule is computed again, so the steps that depend on it are skipped in the
same call. A Job already attempted in that call is not attempted again. A
failure to record one step's skip, withdrawal, or dispatch is logged, and the
other steps are still handled.

A step is therefore dispatched only after every step it depends on
`SUCCEEDED`, and a failed, cancelled, or skipped step stops only the steps that
depend on it. For the inferred Maven pipeline, where `test` depends on `build`,
this is the same order as before #170. When nothing is left to execute, the
Control Plane records the terminal run outcome from the stored Jobs. Running
progression twice leaves terminal Jobs and runs intact.

Progression runs after a push, and after `JobExecutionStatusRecorder` commits a
terminal status for a Job. The recorder calls `JobCompletionListener` once the
transition is committed; it does not wait for the next dispatch.

## Dispatch

Each dispatch has two phases.

First, inside one Job store update, the step is queued, a Runner is selected,
and the selection is recorded as the Job's assignment. When no Runner is
available, the Job stays `QUEUED` without an assignment and a warning is
logged. Every five seconds, a bounded scan walks up to 64 open runs and
advances them from recorded state, including after a Control Plane restart.
An unavailable Runner or an unknown dispatch outcome holds later dispatches
for the rest of that scan. Paging and other work can delay reconciliation
beyond one interval.

GitHub rate-limit responses schedule up to two retries of the push, with at
least one minute of delay and exponential backoff. Numeric `Retry-After` and
`X-RateLimit-Reset` values can lengthen that delay. Pending retries are bounded
to 64 and live only in the Control Plane process; shutdown, excessive delays,
or exhausted attempts require redelivery.
The worker handles each due push independently. A failed push is logged with
its delivery ID, and the scan continues with the remaining due pushes and
queued Jobs. Redelivery is required to try a failed push again.

Second, `RunJob` is sent to the configured Runner endpoint. The assignment
already exists, so a Runner that reports `RUNNING` before its acknowledgment
arrives is accepted. The outcome is then handled as follows:

| Outcome | Result |
| --- | --- |
| Accepted by the assigned Runner process | Job stays `QUEUED` until the running report. |
| Accepted by any other Runner process | Job is cancelled; the steps that depend on it are skipped. |
| Rejected as Runner unavailable | The Control Plane clears the assignment and schedules a retry while the attempt and time budgets allow it. Exhaustion ends the Job with a recorded dispatch reason. Later ready steps wait for another call. |
| Other Runner rejection | Job is cancelled and the rejection reason is logged; the steps that depend on it are skipped. |
| `INVALID_ARGUMENT` or `FAILED_PRECONDITION` | Job is cancelled, because the Runner can never run it; the steps that depend on it are skipped. |
| Any other failure, such as `DEADLINE_EXCEEDED`, `UNAVAILABLE`, or a malformed answer | Job stays `QUEUED` and assigned and is not resent, because the Runner may already be executing it. The remaining ready steps are queued without being sent, as above. |

Each cancellation is logged with the Job, pipeline, step, and reason.

## Assignment and trust

The assignment recorded at dispatch is the only source of Runner attribution:

- `Job.assign` binds a queued, unassigned Job to one Runner process. An
  assigned Job can start only on that process.
- `JobExecutionStatusRecorder` refuses a running or terminal report for a queued
  Job without an assignment, because that Job was never dispatched. It also
  refuses reports from any process other than the assigned one. Both cases are
  `CONFLICT`. See [Job status contract](./job-status-contract.md).
- `JobLogRecorder` accepts log records only from the assigned process. See
  [Runner job logs](./runner-job-logs.md).

An unauthenticated status report therefore cannot create or replace an
assignment. `V3__allow_job_assignment_before_start.sql` lets a `QUEUED` or
`CANCELLED` row keep its assignment. See [Job persistence](./job-persistence.md).

## Concurrency and capacity

All pushes and completions run on one daemon thread named
`pipeline-orchestrator`, with a queue of 64 waiting tasks. Pushes and completions
for one pipeline can therefore never interleave, and a slow GitHub API or Runner
never blocks a webhook request or a status report.

When the queue is full:

- a push is refused, and the webhook answers `503 Service Unavailable` so
  GitHub can redeliver it;
- a completion is logged as an error. Redelivering the push resumes the
  pipeline.

Each GitHub call is bounded by `api-timeout`, and each dispatch by
`zeroyaml.runner.dispatch-deadline`. On shutdown, the worker stops accepting new
tasks and is given up to 10 seconds to drain without interruption. Work still
pending when the process exits can be lost.

The Runner frees its concurrency slot before it sends the terminal report.
Without that, dispatching the next step could be refused as busy by the
execution that just finished. When several steps are ready at once and the
Runner has fewer free slots, it refuses the first step beyond them as
at capacity; that Job and later ready steps wait without an assignment.
The open-run scan retries them as slots free up. See
[Runner execution sandbox](./runner-execution-sandbox.md).

## First scenario

For a repository with a root `pom.xml`, inference (#22) produces two steps:

| Step | Command with `mvnw` at the root | Command without it |
| --- | --- | --- |
| `build` | `sh mvnw --batch-mode -DskipTests package` | `mvn --batch-mode -DskipTests package` |
| `test` | `sh mvnw --batch-mode test` | `mvn --batch-mode test` |

The steps run in the Runner's configured Job image. The default `alpine:3.22`
has no JDK, so set `ZEROYAML_RUNNER_JOB_IMAGE` to a pinned image that provides
one. A command that exits non-zero fails its Job with `NON_ZERO_EXIT` and the
exit code, and the `test` step, which depends on `build`, is skipped.

`PipelineOrchestratorTest` covers this scenario in-process. It replaces only the
repository provider, the Runner selector, and the Runner transport. The run
against a real Runner and Docker is the automated test of #31.

## Run deadlines, cancellation, and retries

| Control Plane property | Default | Behavior |
| --- | --- | --- |
| `zeroyaml.pipeline.job-timeout` | `10m` | Time from a dispatch claim through checkout and execution. Each definitive refusal can receive a new budget on its next dispatch. |
| `zeroyaml.pipeline.run-timeout` | `1h` | Wall-clock budget from run creation. Includes waiting for dependencies, Runner capacity, and dispatch backoff. |
| `zeroyaml.pipeline.max-dispatch-attempts` | `5` | Charged dispatch attempts per Job, including the first. Capacity refusals are excluded. Allowed values are 1 through 10. |

Both timeouts accept durations from `1s` through `24h`. The Runner enforces
the earlier of its local timeout and the absolute Control Plane deadline, which
is itself capped by the run deadline. The Runner allows five seconds of clock skew at admission and execution. A deadline expired beyond that allowance returns DEADLINE_EXPIRED and becomes JOB_TIMEOUT or RUN_TIMEOUT according to its scope. The Runner reports which deadline fired, so outcome classification does not compare service timestamps. Docker
cleanup has its own bounded budget. The periodic scan can settle an unconfirmed
execution one minute after its transmitted deadline if the Runner cannot report.

A capacity acknowledgment clears the assignment without charging the dispatch retry budget. It waits for a free slot within the run deadline. A quarantined Runner closes admission in GetInfo and its next heartbeat. Its explicit rejection holds dispatch without charging retries until readiness recovers or the run deadline expires. An explicit unavailable acknowledgment proves the Runner refused admission.
The Control Plane stores the attempt count, next eligible time, and final reason.
Backoff starts at five seconds, doubles after each refusal, and caps at
80 seconds. Redelivery and restart respect the same budget. A transport error
or malformed acknowledgment leaves the assignment in place. The Runner may
have already executed the command, so the Control Plane waits for a report or
settles the Job after the deadline and cleanup grace. Unconfirmed dispatches use EXECUTION_UNCONFIRMED. Confirmed admissions use JOB_TIMEOUT.
A completed command is never automatically repeated.

Enable the operator API with a high-entropy `ZEROYAML_PIPELINE_OPERATOR_TOKEN`
on the Control Plane and a distinct `ZEROYAML_JOB_CANCELLATION_KEY` shared by the
Control Plane and Runner. Both values require at least 32 bytes. Configure
native HTTPS with `server.forward-headers-strategy=NONE` and keep both values in
the deployment's secret store. Proxies must connect to the Control Plane over
HTTPS. Grant the operator token only to callers authorized to inspect and stop
all runs. Obtain the numeric run ID from the Control Plane's run log or the
`pipeline_run.id` column.

- `GET /api/v1/pipeline-runs/{id}` returns the [v1 run summary](#run-summary-api-v1).
  Send the token as an `Authorization: Bearer` header.
- `POST /api/v1/pipeline-runs/{id}/cancel` persists an idempotent stop request.
  It returns `202` while stopping and `200` for an already terminal run.
  Poll the read endpoint for the terminal outcome.

A stop request closes admission and cancels pending Jobs. A separate executor with two workers and a queue of 64 sends cancellation signals, with a persisted 30-second cooldown per Job. An unreachable Runner cannot block the pipeline worker. Queue overload is retried by a later scan. Active Jobs settle when their terminal reports arrive or the
Runner confirms a previously admitted sandbox is gone. If the Runner is
unreachable, its deadline still bounds execution and the scan settles the run
after cleanup grace. Reports for Jobs that finished before the stop stay in
their recorded state. Explicit cancellation ends the run as `CANCELLED` with
`USER_CANCELLED`, a run deadline ends it as `FAILED` with `RUN_TIMEOUT`, and
otherwise a failed step or exhausted dispatch produces a failed run with the
recorded reason. Cancellation observed by the Runner is retained as the
existing `CANCELLED` execution failure reason when it sends a terminal report.

## Run summary API v1

`GET /api/v1/pipeline-runs/{id}` returns `200 OK` with a JSON summary and
`Cache-Control: no-store`. The run and its Jobs are read together from
PostgreSQL, so a restart preserves the recorded outcome and final duration.

| Field | Value |
| --- | --- |
| `id` | Numeric run ID. |
| `status` | `PENDING`, `RUNNING`, `SUCCEEDED`, `FAILED`, or `CANCELLED`. |
| `stopReason` | `USER_CANCELLED`, `RUN_TIMEOUT`, or `null`. An active run can have a stop reason while its Jobs settle. |
| `failureCode` | Final run failure or cancellation code, or `null` while active or after success. |
| `commit` | Recorded revision. A GitHub push uses its commit SHA. |
| `trigger` | `GITHUB_PUSH` for a run created from a verified GitHub push. Runs without recorded trigger metadata, including those created before migration V7, report `UNKNOWN`. Redelivery preserves the original value. |
| `durationMs` | Whole milliseconds from run creation through the time of the read for active runs, or through persisted completion for terminal runs. This includes queueing and cleanup. Clock skew is clamped to zero. |
| `jobs` | Job outcomes sorted by step position and then by Job ID. Each entry has `id` (UUID), `stepName`, `position` (one-based), `status`, `failureCode`, and `exitCode`. The code is the recorded execution or dispatch failure code when available. The code and exit code are `null` when unavailable. |

Use the operator credentials and HTTPS setup described above. The read returns
`404` for an unknown run or when the API is disabled, `403` for plaintext access
when enabled, `401` for missing or invalid credentials, and `400` for an
authenticated request with a malformed numeric ID. Job responses expose status
and outcome codes. Repository locations, commands, and raw failure messages stay
in the Control Plane.

## Limits

- Repository pushes waiting in the process-local queue still need redelivery
  after a restart. The open-run scan reconciles plans already persisted.
- Dispatch reaches one configured Runner endpoint. Several registered Runners
  require routing before all can be used.
- Queueing, cancellation, and skipping publish no dedicated lifecycle event.
- The cancellation RPC authenticates its command. Runner status reporting
  remains on its existing transport. Mutual transport authentication is
  Phase 6 work.
