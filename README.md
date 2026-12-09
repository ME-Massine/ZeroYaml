# ZeroYAML

![ZeroYAML: CI/CD without the YAML](docs/images/zeroyaml-banner.png)

ZeroYAML is a developer platform that turns a connected Git repository
into an executable CI/CD pipeline without requiring developers to write
and maintain large YAML workflow files.


## New contributor?

If this is your first time working on ZeroYAML, read:

[Developer Guide](./DEVELOPER_GUIDE.md)

It explains the repository structure, architecture, prerequisites,
development workflow, and the purpose of the main files and folders.

To bring the platform up locally and follow one signed GitHub `push` through
an executed pipeline, follow:

[Local End-to-End Development Workflow](./docs/local-development-workflow.md)

It gives the startup order for infrastructure, Control Plane, and Runner, the
required configuration and safe secret handling, a local push fixture that
needs no GitHub access, the supported signed `push` scenario with its
succeeded and failed pipelines, the expected states and persistence checks, and
troubleshooting for the webhook, orchestration, gRPC, Docker, and PostgreSQL
boundaries. Its PowerShell blocks were run by hand with local deviations, and
its Linux and macOS bash blocks and a Runner started with `go run` on Windows
have not been run; the workflow records exactly what was executed.
The [Developer Guide](./DEVELOPER_GUIDE.md) also describes how to run the
automated first-pipeline end-to-end test.


## Architecture

ZeroYAML is divided into two main planes:

### Control Plane

Responsible for:

- API
- GitHub integration
- webhook processing
- pipeline orchestration
- scheduling
- execution coordination

Technology:

- Java 21
- Spring Boot

### Execution Plane

Responsible for executing pipeline jobs in isolated environments.

Technology:

- Go
- Docker
- gRPC

Runner job output can be delivered to the Control Plane through a dedicated
mTLS endpoint with bounded capture and explicit completion metadata. Retained
output is readable over HTTPS through `GET /api/v1/jobs/{jobId}/logs` once a bearer
token is configured in `ZEROYAML_JOB_LOGS_READ_TOKEN`. Enabling the reader also
requires native HTTP-server TLS and `server.forward-headers-strategy=NONE`;
proxies must use HTTPS to the Control Plane. See
[Runner job logs](./docs/architecture/runner-job-logs.md) for configuration,
ordering, and retention limits.

### Infrastructure

The local development environment contains:

- PostgreSQL
- Redis
- Kafka

## Runner log configuration

Runner log delivery is disabled by default. Enabling it through the
`ZEROYAML_JOB_LOGS_*` settings overrides the daemon default log driver for Job
containers with bounded `local` logging so Engine log following remains readable
and bounded. Disabled delivery preserves the daemon log driver and starts no
log follower.

## Pipeline runs

The Control Plane records terminal outcomes and uses bounded dispatch retries.
An operator can inspect or cancel a run over HTTPS after configuring credentials.
See [Pipeline orchestration](./docs/architecture/pipeline-orchestration.md#run-deadlines-cancellation-and-retries)
for API setup, deadlines, retry limits, and failure codes.

## Repository structure

```text
ZeroYAML/
├── control-plane/
├── runner/
├── infra/
└── docs/
    └── architecture/
