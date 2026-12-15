# GitHub check runs

When check publication is enabled, each verified GitHub branch push for an
active repository connection gets one `ZeroYAML` check on its tip commit.
GitHub redeliveries reuse the same check. A separate push to the same commit
gets its own check. Ping, tags, branch deletions, and pushes for inactive or
unconnected repositories do not start a pipeline or create a check.

| ZeroYAML outcome | GitHub check |
| --- | --- |
| Pending | Queued |
| Running | In progress |
| Succeeded | Success |
| Failed or timed out | Failure |
| Cancelled | Cancelled |
| No supported build file | Skipped |
| Conflicting build files | Failure |

GitHub accepts a skipped check as passed when a branch requires it. Conflicting
build files therefore fail the check, because ZeroYAML built and tested nothing.

A failure from a recorded run identifies the first failed step, its failure
code and exit code when present, and the [protected Job log endpoint](runner-job-logs.md).
A dispatch failure identifies the step that could not start. Check details
link to the [run summary](pipeline-orchestration.md#run-summary-api-v1) once
the run exists. Readers need the corresponding operator or log-read bearer
token to use those endpoints. A Job with no retained output returns 404 from
its log endpoint. Check output never includes raw logs, commands, Runner
messages, or bearer tokens.

## Configure a GitHub App

Grant the App **Checks: read and write** and install it only on repositories
whose checks the Control Plane should publish. See the [GitHub Checks API](https://docs.github.com/en/rest/checks/runs).
Configure the environment on the Control Plane with all three values.

| Variable | Purpose |
| --- | --- |
| `ZEROYAML_GITHUB_CHECKS_APP_ID` | Numeric GitHub App ID for lookup and recovery. |
| `ZEROYAML_GITHUB_CHECKS_TOKEN_FILE` | Protected file containing the GitHub App installation access token. |
| `ZEROYAML_GITHUB_CHECKS_DETAILS_BASE_URL` | HTTPS base URL that serves the run summary and Job log endpoints. |

The deployment is responsible for rotating the token before its one-hour
expiry and replacing the file atomically. See [GitHub's installation token guide](https://docs.github.com/en/apps/creating-github-apps/authenticating-with-a-github-app/generating-an-installation-access-token-for-a-github-app). The publisher reads the file
on each GitHub request. Use the same App and installation across Control Plane
instances that share a database. The publisher uses the existing
`zeroyaml.github.repository.api-base-url` and `api-timeout` settings. The read-only
`ZEROYAML_GITHUB_API_TOKEN` still serves repository inspection independently.

## Delivery and recovery

PostgreSQL retains the delivery identity, plan association, remote check ID,
and publication progress. The background publisher looks up a check by its
external ID before creating it, which also recovers a create whose response
was lost. A publisher claims a check for two minutes and holds no transaction
during the GitHub call. A publisher that stops mid-call leaves the check to the
next one after the claim expires. Early pipeline completion can skip the
in-progress check, while queued is always the initial write. Publication retries
start at one minute and back off. After eight consecutive errors, correct
the cause and redeliver the push to resume checks for that delivery.

A GitHub rate limit covers the whole installation token. The Control Plane
instance that receives it pauses all check publication until the limit resets,
and the refused attempt does not count toward the eight errors.

A check, plan, or outcome that PostgreSQL does not accept stays in memory, in order, and
is written before the next publication. Pipeline execution does not wait for it.

Pipeline execution has its own lifecycle. To disable publication, clear all three check
settings and restart the Control Plane. Keep the `github_check_run` data so
re-enabling checks can reuse existing remote IDs. A database rollback requires a
backup and Flyway history from before the migration that creates that table.

When a repository inspection fails, runs out of rate-limit retries, or an
unexpected error prevents the run from being recorded, the check reports a
failure. A redelivery that creates a run moves the same check back to queued or
in progress, and then to the run's terminal result. Pending inspection work and
its rate-limit retries are held in memory. When the Control Plane stops before it
records a run or an inspection result, the check reports an internal error 15
minutes after the last scheduled attempt. Redeliver the push to resume that work.
Historical runs do not receive checks retroactively.

GitHub's create endpoint has no idempotency key. A create whose side effect
remains invisible to the lookup after the retry delay could still duplicate
a check. Lookup is scoped to the configured App and capped at ten pages.
Reaching the cap defers publication until the matching check can be found
within that bound.
