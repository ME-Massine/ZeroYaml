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
| `ZEROYAML_ARTIFACTS_DIRECTORY` | empty, disabled | Persistent POSIX directory outside the checkout; owner-only permissions (0700) |
| `ZEROYAML_ARTIFACTS_MAX_JOB_BYTES` | `104857600` | Maximum archive bytes per Job |
| `ZEROYAML_ARTIFACTS_MAX_TOTAL_BYTES` | `1073741824` | Aggregate retained/staged archive bytes |
| `ZEROYAML_ARTIFACTS_RETENTION_SECONDS` | `604800` | Seven days from first accepted chunk |

Set `ZEROYAML_JOB_ARTIFACTS_ENABLED=true` on the Runner after deploying the new
Control Plane. This requires configured mTLS log delivery. Invalid flag values and missing mTLS configuration fail before Runner
registration. The Runner enforces its own 100 MiB upper bound, including tar
headers and padding; larger server limits do not increase this bound.

Use a persistent volume and back up it and PostgreSQL together. All Control Plane
replicas must see the same private directory. PostgreSQL advisory locks serialize
per-Job file operations and aggregate accounting across replicas. The service creates missing directories with mode 0700 and rejects a
configured directory unless it is private (mode 0700) and the service can
read, write, and traverse it. Deploy with a private,
service-owned volume and trusted parent directories. The artifact store requires
POSIX permissions, directory sync, and reliable advisory file locks; leave it
disabled on filesystems that do not support these features. Avoid out-of-band file edits. Stop old Control Plane artifact writers before
upgrading to V10: older writers do not reserve bytes in the new ledger. V10 rejects
new uploads until the background worker charges existing files. Artifact metadata
uses a separate, lazy database pool with up to six connections per replica: four
uploads, one download open, and one cleanup worker. Stalled artifact disk I/O
cannot borrow lifecycle pool connections. Allow these extra connections in the
PostgreSQL connection budget when artifacts are enabled. An upload borrows one
artifact connection and holds a per-Job session advisory lock
(namespace 178179, UUID hash key) through disk I/O. Hash collisions serialize
those Jobs safely. Aggregate quota changes use global lock 178178 only inside
short reservation/publication transactions, with no file writes or fsync under
that lock. Downloads and reaper candidates use the same per-Job lock; inventory
runs outside it. Locks have bounded waits, and session locks are released before
returning pooled connections. Four artifact handlers can run concurrently per
replica, leaving four output workers for logs.

## Capture and publication

Jobs explicitly write selected output below `/workspace/artifacts/`. Collection
is independent of the command working directory. Docker copies that directory as
a tar stream after normal command exit (both zero and nonzero), before container
and workspace removal. The Runner does not follow the collection-root symlink:
only an actual directory named `artifacts` is accepted as the first tar entry.
The tar preserves the `artifacts/` prefix. No host extraction occurs; only a
bounded header prefix and one transfer chunk are buffered. The
Control Plane stores opaque bytes under a server-derived UUID filename and never
extracts or executes entries. Consumers must inspect archives before extraction,
including any links or filenames produced by an untrusted Job.

Collection is bounded by two minutes and is shortened or skipped to leave time
for Docker cleanup, final job-log flushing, and the configured terminal status
report timeout before the execution deadline. With defaults, capture needs
more than 85 seconds remaining at command exit (two 30-second removals, three
5-second CLI allowances, a 5-second final log flush, and a 5-second status
report). Configure both the job and pipeline deadlines to leave this reserve
plus the expected command and capture time. The Runner warns when the reserve
leaves no time to capture. It also skips after timeout, cancellation, checkout
failure, or Runner shutdown. A missing directory is normal and is not warned
about. Rejected roots, oversize output, Docker failures, and upload failures
are logged with bounded, stable diagnostics and preserve the command outcome. Delivery warnings include the gRPC status
code without logging the remote message or archive content. Cleanup always
follows collection. No automatic retry occurs after an ambiguous failure. When the server explicitly
refuses a chunk before writing or an empty completion marker before metadata
publication, the Runner retries that same request with capped jittered backoff
until the capture deadline. An unpublished bundle is never downloadable. Individual RPCs
remain bounded by the configured status-report call timeout. After Docker exits,
stream draining continues within the capture deadline before the Runner publishes.

`JobArtifactService.PutArtifact` in `artifact.proto` accepts sequential chunks at
an exact byte offset and a separate empty completion marker. The assignment must
match a queued or running Job that belongs to a run. Offset gaps, replays, and
writes to complete bundles fail with `FAILED_PRECONDITION`; attribution failures
return `PERMISSION_DENIED`; limits return `RESOURCE_EXHAUSTED`. Temporary worker or cross-replica lock contention returns `ABORTED`
when the chunk has not been written or the empty completion marker cannot
acquire the quota lock before publication. In the latter case, the synced file
remains staged, retaining its existing quota charge until the marker is retried
or the upload expires. I/O, database commit and uncertain failures do not return
this retryable status. Old servers return
`UNIMPLEMENTED`, which leaves capture best effort without affecting Job status.
No protobuf numbers or existing lifecycle states change.

V9 adds PostgreSQL metadata for run identity, byte count, completion, and expiry.
V10 adds a durable aggregate and per-archive charges. An upload reserves any
additional bytes in a separate commit before writing, while retaining the
accounting lock. Full-sized chunks reserve up to 1 MiB at a time, clipped by the
per-Job and aggregate quotas. Later chunks inside that reservation do not need
another reservation transaction. Admission reads ownership, offset and quota in
one snapshot after acquiring the lock. Publication syncs both the file and
archive directory before committing metadata and releasing unused reservation. The first chunk also commits its staging metadata before the filesystem
write, so brief foreign-key checks do not hold job or run locks across fsync.
Admission reads the ledger and does not scan the volume.
The reaper releases excess charge only after truncating a rolled-back tail or
reclaiming an orphan, including if its Job record was removed. Only committed,
complete bundles can be read. Collection and publication happen before terminal
status reporting. Expiry never extends on reads or writes. Both staged and
published bundles count toward quotas, with at most 1024 bundles. There is no
eviction of unexpired output to make room for another Job.

Admission and download enforce expiry without reconciling unrelated files. A
periodic sweep requested every minute on a dedicated single worker inventories
files outside the accounting lock, then takes that lock per candidate and
rechecks its current state before changing anything. Unexpected entries and
candidate failures are reported without stopping unrelated cleanup. Unreclaimed
bytes and entries remain charged. The reaper syncs the archive directory before
releasing quota for an unlink, including when a prior sweep left the file absent
but did not durably finish the deletion. File writes and sweeps do not hold lifecycle
row locks or run on the pipeline scheduler.
An open download may finish after expiry. Readers in one process share a locked
descriptor but keep independent offsets; an interrupted download cannot close
the descriptor used by the others. Busy archives remain charged while the sweep
continues and are retried on a later sweep. If a download's database transaction fails, its reader is released
before returning an error. Metadata and files survive service restart. Filesystem
loss cannot be repaired from metadata. Rollback requires disabling capture,
backing up bundles and the database together, and restoring a database backup
from before the artifact migrations; do not edit Flyway history in place.

### Migration sequencing for open PRs

Main includes check-run migration V8 from merged PR #300. This branch includes
that main change and uses V9 for artifact metadata and V10 for disk accounting.
Unmerged PR #297 must rebase and take versions above V10. Recheck main before
merging. Never renumber deployed migrations; restore a pre-artifact database
backup for disposable local databases that applied the previous V8/V9 numbering.

## Download

`GET /api/v1/pipeline-runs/{runId}/jobs/{jobId}/artifacts` streams the archive with
`Content-Type: application/x-tar`, attachment filename `artifacts.tar`,
`Cache-Control: no-store`, and `X-Content-Type-Options: nosniff`. Each successful
download declares `Content-Length` from the committed archive metadata. If a
lease expires or streaming fails before that many bytes arrive, clients and
proxies can detect the incomplete response rather than accept a short archive
as a complete download.

The reader uses `ZEROYAML_JOB_LOGS_READ_TOKEN` and the existing native HTTPS
policy: TLS plus explicit `server.forward-headers-strategy=NONE` are required.
Missing/incorrect tokens return `401`, plaintext returns `403`, and a disabled
reader returns `404`. Unknown, mismatched-run, unpublished, disabled-storage, and
expired bundles return `404`. Only one artifact download can open its stream at a
time per replica; opening waits only briefly for the accounting lock. Temporary
contention returns `503` with `Retry-After: 1`. The shared operator token grants access to every
retained artifact; user-level authorization and a browser UI are outside #178.
Artifact contents may contain secrets; there is no automatic redaction.

## Verification

`JobArtifactIntegrationTest` runs on POSIX test hosts (skipped on Windows) and
exercises PostgreSQL migrations, filesystem recovery,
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

PR #299 review: staged uploads expire after five minutes of inactivity. Active downloads hold shared filesystem locks; expiry retains their files and quota until the last stream closes, including across replicas. The shared volume must support advisory file locks. Four artifact handlers leave four listener workers for logs. Chunks are filled to 64 KiB before each RPC, with only the final chunk shorter.

Downloads have a five-minute total lease and a 30-second idle lease, checked
independently every second. Progress refreshes only the idle timer. An expired
stream is closed even when the servlet is blocked writing to a client, releasing
its share of the file lock; remaining readers keep their own leases. Reclamation
can then run on the next sweep. The client may see a truncated response when its
lease expires, and must download again. These bounds limit retention extensions
from a stalled client; they do not bound a filesystem operation stalled in the OS.

The shared listener maps only artifact call-limit refusal, before a handler is
invoked, to ABORTED. The Runner already retries that status with bounded jitter
until its capture deadline. Log and status refusals retain RESOURCE_EXHAUSTED;
byte and bundle quotas also remain non-retryable RESOURCE_EXHAUSTED. Generic
UNAVAILABLE/CANCELLED transport outcomes remain non-retryable because they can
also follow a committed write whose acknowledgement was lost.
