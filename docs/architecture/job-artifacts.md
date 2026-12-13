# Job artifacts

Issue #178 adds one opaque tar bundle per Job, scoped to its durable numeric
`pipeline_run.id` and UUID Job identity. The Control Plane owns attribution,
size limits, retention, publication, and download. The Runner collects files;
it does not decide retention or pipeline outcomes.

## Enablement

Capture is disabled by default. Configure the existing mTLS output endpoint and
certificates on both services as described in [Runner job logs](runner-job-logs.md).
The artifact RPC shares that listener, bounded executor, concurrent-call limits,
and certificate URI SAN identity. The listener accepts messages up to 72 KiB;
log payload validation remains at 4096 bytes. Artifact chunks are at most 64 KiB.
Each upload also checks the immutable Runner process assignment recorded by dispatch.
No artifact RPC is installed on the plaintext registration/status endpoint.

Control Plane settings (environment variables or corresponding Spring properties):

| Environment variable | Default | Meaning |
| --- | --- | --- |
| `ZEROYAML_ARTIFACTS_DIRECTORY` | empty, disabled | Private persistent directory outside the checkout; writable by the service account only |
| `ZEROYAML_ARTIFACTS_MAX_JOB_BYTES` | `104857600` | Maximum archive bytes per Job |
| `ZEROYAML_ARTIFACTS_MAX_TOTAL_BYTES` | `1073741824` | Aggregate retained/staged archive bytes |
| `ZEROYAML_ARTIFACTS_RETENTION_SECONDS` | `604800` | Seven days from first accepted chunk |

Set `ZEROYAML_JOB_ARTIFACTS_ENABLED=true` on the Runner after deploying the new
Control Plane. This requires configured mTLS log delivery. Invalid flag values
fail startup. The Runner enforces its own 100 MiB upper bound, including tar
headers and padding; larger server limits do not increase this bound.

Use a persistent volume and back up it and PostgreSQL together. All Control Plane
replicas must see the same private directory. A PostgreSQL advisory transaction
lock serializes accounting and file operations across replicas. The service does
not provision filesystem permissions; deployment must keep the directory private
and avoid out-of-band file edits. Stop old Control Plane artifact writers before
upgrading to V9: older writers do not reserve bytes in the new ledger. V9 rejects
new uploads until the background worker charges existing files. The configured
database pool must allow at least two connections for a quota reservation,
in addition to capacity for unrelated Control Plane work.

## Capture and publication

Jobs explicitly write selected output below `/workspace/artifacts/`. Collection
is independent of the command working directory. Docker copies that directory as
a tar stream after normal command exit (both zero and nonzero), before container
and workspace removal. No host extraction or archive buffering occurs. The
Control Plane stores opaque bytes under a server-derived UUID filename and never
extracts or executes entries. Consumers must inspect archives before extraction,
including any links or filenames produced by an untrusted Job.

Collection is bounded by two minutes and is shortened or skipped to leave time
for Docker cleanup, final job-log flushing, and the configured terminal status
report timeout before the execution deadline. It is also skipped after timeout,
cancellation, checkout failure, or Runner shutdown. Missing
directories, oversize output, or delivery failures produce a safe warning and
preserve the original command outcome. Cleanup always follows collection. No
automatic retry occurs after a write or an ambiguous failure; a failed upload
never becomes downloadable. The Runner makes a bounded retry of the same chunk
only when the server explicitly rejects it before writing due to contention.

`JobArtifactService.PutArtifact` in `artifact.proto` accepts sequential chunks at
an exact byte offset and a separate empty completion marker. The assignment must
match a queued or running Job that belongs to a run. Offset gaps, replays, and
writes to complete bundles fail with `FAILED_PRECONDITION`; attribution failures
return `PERMISSION_DENIED`; limits return `RESOURCE_EXHAUSTED`. Temporary worker
contention returns `ABORTED` before any write. Old servers return
`UNIMPLEMENTED`, which leaves capture best effort without affecting Job status.
No protobuf numbers or existing lifecycle states change.

V8 adds PostgreSQL metadata for run identity, byte count, completion, and expiry.
V9 adds a durable aggregate and per-archive charges. An upload reserves any
additional bytes in a separate commit before writing, while retaining the
accounting lock. Admission reads the ledger and does not scan the volume.
The reaper releases excess charge only after truncating a rolled-back tail or
reclaiming an orphan, including if its Job record was removed. Only committed,
complete bundles can be read. Collection and publication happen before terminal
status reporting. Expiry never extends on reads or writes. Both staged and
published bundles count toward quotas, with at most 1024 bundles. There is no
eviction of unexpired output to make room for another Job.

Admission and download enforce expiry without reconciling unrelated files. A
periodic sweep requested every minute on a dedicated single worker inventories
files outside the accounting lock, then takes that lock per candidate and
rechecks its current state before changing anything. Unreclaimed bytes and
entries remain charged. Artifact I/O cannot block the pipeline scheduler.
An open download may finish after expiry. Readers in one process share a locked
descriptor but keep independent offsets; an interrupted download cannot close
the descriptor used by the others. Busy archives remain charged while the sweep
continues and are retried on a later sweep. If a download's database transaction fails, its reader is released
before returning an error. Metadata and files survive service restart. Filesystem
loss cannot be repaired from metadata. Rollback of V8 requires disabling capture,
backing up bundles and database together, and restoring a pre-V8 database backup;
do not edit Flyway history in place.

## Download

`GET /api/v1/pipeline-runs/{runId}/jobs/{jobId}/artifacts` streams the archive with
`Content-Type: application/x-tar`, attachment filename `artifacts.tar`,
`Cache-Control: no-store`, and `X-Content-Type-Options: nosniff`.

The reader uses `ZEROYAML_JOB_LOGS_READ_TOKEN` and the existing native HTTPS
policy: TLS plus explicit `server.forward-headers-strategy=NONE` are required.
Missing/incorrect tokens return `401`, plaintext returns `403`, and a disabled
reader returns `404`. Unknown, mismatched-run, unpublished, disabled-storage, and
expired bundles return `404`. Only one artifact download can open its stream at a
time per replica; opening does not wait for the accounting lock. Temporary
contention returns `503` with `Retry-After: 1`. The shared operator token grants access to every
retained artifact; user-level authorization and a browser UI are outside #178.
Artifact contents may contain secrets; there is no automatic redaction.

## Verification

`JobArtifactIntegrationTest` exercises PostgreSQL migrations, filesystem recovery,
gRPC upload, authenticated HTTP download, restart persistence, publication,
attribution, offsets, retention, and size limits. Runner unit tests cover byte
preservation, bounds, and send failures. The opt-in real-Docker regression
`TestDockerExecutionCapturesArtifactBeforeCleanup` checks archives and cleanup
for successful and failed commands:

```powershell
Push-Location runner
$env:ZEROYAML_RUNNER_DOCKER_TESTS = '1'
go test -count=1 -run TestDockerExecutionCapturesArtifactBeforeCleanup ./internal/sandbox/
Remove-Item Env:ZEROYAML_RUNNER_DOCKER_TESTS
Pop-Location
```

PR #299 review: staged uploads expire after five minutes of inactivity. Active downloads hold shared filesystem locks; expiry retains their files and quota until the last stream closes, including across replicas. The shared volume must support advisory file locks. One artifact handler at a time reserves seven listener workers for logs. Chunks are filled to 64 KiB before each RPC, with only the final chunk shorter.
