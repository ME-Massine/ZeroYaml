# Issue #178 local handoff

The branch `feat/issue-178-job-artifacts` starts from upstream `main` at
`a3657e0`. Nothing was staged, committed, pushed, or published by this task.
Issue #178 remains open pending human review and merge.

Changes span the additive protobuf artifact contract and generated Go bindings,
Runner archive collection before cleanup, the existing mTLS output listener,
PostgreSQL migration V7, filesystem quota/retention storage, authenticated HTTP
downloads, tests, and onboarding/architecture/progress documentation. No code
from the separate run-summary or structured-log pull requests is included.

Defaults chosen: fixed workspace artifacts/ directory, one opaque tar archive
per Job, seven days from first chunk, 100 MiB per Job, 1 GiB aggregate, 1024 bundles.
See [Job artifacts](architecture/job-artifacts.md) for setup, contracts, retention,
compatibility, rollback planning, and limitations. Capture is opt-in.

Local checks: Control Plane verification reported 661 tests (zero failures or
errors; three opt-in skips). Runner tests, vet, and the real-Docker artifact
capture test passed. The working-tree Maven attempt failed on generated class
files disappearing during editor builds; isolated source verification avoids
that interference. Required remote checks have not run for this branch.

The PowerShell commands below are for human execution only. The existing origin
remote is the ME-Massine fork; the pull request targets MohamedMBG/ZeroYaml main.
Review all files, including untracked additions, before staging. Required remote
checks and two approvals remain pending. Use a human squash merge after resolving
all review threads.

```powershell
$issueFiles = @(
    'DEVELOPER_GUIDE.md',
    'README.md',
    'control-plane/src/main/java/io/zeroyaml/controlplane/execution/GrpcJobArtifactService.java',
    'control-plane/src/main/java/io/zeroyaml/controlplane/execution/JobArtifactReadController.java',
    'control-plane/src/main/java/io/zeroyaml/controlplane/execution/JobArtifactStore.java',
    'control-plane/src/main/java/io/zeroyaml/controlplane/execution/JobLogGrpcServer.java',
    'control-plane/src/main/resources/db/migration/V7__create_job_artifact.sql',
    'control-plane/src/test/java/io/zeroyaml/controlplane/execution/JobArtifactIntegrationTest.java',
    'control-plane/src/test/java/io/zeroyaml/controlplane/execution/JobLogTlsTest.java',
    'docs/architecture/job-artifacts.md',
    'docs/issue-178-handoff.md',
    'docs/project-progress.md',
    'proto/runner/v1/artifact.proto',
    'runner/cmd/runner/main.go',
    'runner/gen/runner/v1/artifact.pb.go',
    'runner/gen/runner/v1/artifact_grpc.pb.go',
    'runner/internal/joblogs/artifacts.go',
    'runner/internal/sandbox/artifacts.go',
    'runner/internal/sandbox/artifacts_test.go',
    'runner/internal/sandbox/sandbox.go'
)
git status --short
git diff --check
git diff -- $issueFiles
# Review new files listed by git status too; unstaged git diff omits them.
git add -- $issueFiles
git diff --cached --check
git diff --cached --stat
git commit -m "feat(artifacts): retain and download job bundles"
git push -u origin feat/issue-178-job-artifacts

$prBody = [string]::Join([Environment]::NewLine, @(
    '## Summary',
    '',
    'Capture artifacts/ after normal Job exit with bounded mTLS uploads, durable filesystem bundles, PostgreSQL metadata, quotas, expiry, and authenticated HTTPS downloads.',
    '',
    '## Issue tracking',
    '',
    'Closes #178. This change belongs to active Phase 4.',
    '',
    '## Project progress',
    '',
    'Updated docs/project-progress.md with local, unmerged implementation status.',
    '',
    '## Validation',
    '',
    '- Control Plane mvnw.cmd --batch-mode verify: passed in an isolated source copy after working-tree editor/generated-class interference.',
    '- Runner go test ./... and go vet ./...: passed.',
    '- ZEROYAML_RUNNER_DOCKER_TESTS=1 go test -count=1 -run TestDockerExecutionCapturesArtifactBeforeCleanup ./internal/sandbox/: passed.',
    '- git diff --check: passed.',
    '',
    '## Risks and follow-up',
    '',
    'Private persistent storage must be shared across replicas and backed up with PostgreSQL. Reads use the shared log token. Archives are opaque and unredacted. Capture is opt-in and limited to 100 MiB and 30 seconds within the execution deadline. Interrupted Jobs skip collection. Obtain two approvals, required remote checks, and human squash merge.'
))
gh pr create --repo MohamedMBG/ZeroYaml --base main --head ME-Massine:feat/issue-178-job-artifacts --title "feat(artifacts): retain and download job bundles" --body $prBody
```
