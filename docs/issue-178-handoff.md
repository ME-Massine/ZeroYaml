# PR #299 review handoff

The six requested fixes are implemented locally. Upstream main (#175 through
#296) has been merged with --no-commit. Its automatic merge changes are in the
index. The progress conflict content is resolved, but Git still requires the
human staging step below to mark resolution. No commit, push, PR comment, or
review-thread update was performed.

V8 replaces the unpublished artifact V7; do not rename a migration already
applied in a deployed environment. Restore a pre-artifact database backup for
local environments that applied the old unmerged V7 before testing this branch.
Artifact downloads require a shared filesystem with reliable advisory locks.
Incomplete uploads expire after five minutes of inactivity. Artifact handler
admission is bounded to one worker. Filled 64 KiB chunks have a two-minute
collection deadline, still capped by the Job deadline.

Review all automatic upstream merge changes and the local review fixes before
committing. These commands update existing PR #299; no new PR is needed.

```powershell
$reviewFiles = @(
    'control-plane/src/main/java/io/zeroyaml/controlplane/execution/GrpcJobArtifactService.java'
    'control-plane/src/main/java/io/zeroyaml/controlplane/execution/JobArtifactStore.java'
    'control-plane/src/main/resources/db/migration/V7__create_job_artifact.sql'
    'control-plane/src/main/resources/db/migration/V8__create_job_artifact.sql'
    'control-plane/src/test/java/io/zeroyaml/controlplane/execution/JobArtifactAdmissionTest.java'
    'control-plane/src/test/java/io/zeroyaml/controlplane/execution/JobArtifactIntegrationTest.java'
    'runner/internal/sandbox/artifacts.go'
    'runner/internal/sandbox/artifacts_test.go'
    'docs/project-progress.md'
    'docs/architecture/job-artifacts.md'
    'docs/issue-178-handoff.md'
)
git status --short
git diff --check
git diff --cached --stat
git diff -- $reviewFiles
git add -- $reviewFiles
git diff --cached --check
git diff --cached
git commit -m "fix(artifacts): address PR 299 review and merge main"
git push origin feat/issue-178-job-artifacts
```

Required remote checks, two approvals, review-thread resolution, and human squash
merge remain pending. No changes were pushed and no PR was created or updated.

Review validation: isolated Control Plane `mvnw.cmd --batch-mode verify` passed
with 667 tests, zero failures/errors, and 3 opt-in skips. Runner `go test ./...`,
`go vet ./...`, and the opt-in real-Docker artifact capture test passed.
The initial database/Docker checks failed while Docker Desktop was stopped;
Docker Desktop was started and those checks passed on rerun. `git diff --check`
passed. No publishing actions were performed.
