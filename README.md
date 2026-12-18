# ZeroYAML

![ZeroYAML: CI/CD without the YAML](docs/images/zeroyaml-banner.png)

<p align="center">
  <strong>From Git push to isolated pipeline execution, without hand-written workflow YAML.</strong>
</p>

<p align="center">
  <a href="https://github.com/MohamedMBG/ZeroYaml/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/MohamedMBG/ZeroYaml/actions/workflows/ci.yml/badge.svg?branch=main"></a>
  <img alt="Java 21" src="https://img.shields.io/badge/Java-21-ED8B00">
  <img alt="Spring Boot" src="https://img.shields.io/badge/Spring_Boot-4.1.1-6DB33F">
  <img alt="Go" src="https://img.shields.io/badge/Go-1.27.1-00ADD8">
  <img alt="Docker" src="https://img.shields.io/badge/Docker-isolated_jobs-2496ED">
</p>

[Architecture](#architecture) · [Pipeline lifecycle](#pipeline-lifecycle) · [Technology stack](#technology-stack) · [Getting started](#getting-started) · [Project status](#project-status)

## Overview

ZeroYAML is an event-driven CI/CD platform that infers executable pipelines from a connected Git repository instead of requiring developers to author workflow YAML. It separates orchestration from execution: a Java control plane decides what runs and when, while a Go runner executes jobs in Docker containers.

The current end-to-end implementation supports signed GitHub branch-push events and deterministic Maven pipeline inference.

## Capabilities

| Capability | Current implementation |
| --- | --- |
| GitHub integration | Signed push webhook verification and normalized repository events |
| Pipeline inference | Root `pom.xml` detection; ordered build and test steps; unsupported or ambiguous repositories reported explicitly |
| Orchestration | Versioned execution plans, dependency-aware scheduling, plan validation, run cancellation, deadlines and bounded dispatch retries |
| Runner management | Registration, heartbeat-based liveness and healthy Docker-capable runner selection |
| Execution | Isolated Docker jobs, revision checkout, workspace cleanup and execution status reporting |
| Persistence | PostgreSQL-backed repository metadata, runs and job states |
| Observability | Optional bounded job logs over mTLS and optional Kafka lifecycle events |

## Architecture

The Control Plane owns pipeline policy and authoritative execution state. The Runner owns job execution and reports facts back to the Control Plane.

```mermaid
flowchart LR
    GH["GitHub repository"] -->|"Signed push webhook"| IN
    subgraph CP["Control Plane — Java / Spring Boot"]
        IN["Webhook ingress"] --> N["Event normalization"]
        N --> I["Repository inspection & inference"]
        I --> P["Plan validation & job creation"]
        P --> S["Dependency-aware scheduler"]
        R["Runner registry & liveness"] --> S
        ST["Job status reconciliation"] --> S
    end
    I -->|"Git Trees API"| GH
    P --> DB[("PostgreSQL")]
    ST --> DB
    P -.->|"Optional lifecycle events"| K["Kafka"]
    ST -.->|"Optional lifecycle events"| K
    subgraph EP["Execution Plane — Go"]
        RUN["Runner gRPC service"] --> D["Docker sandbox"]
        D --> J["Isolated job container"]
    end
    S -->|"RunJob RPC"| RUN
    RUN -->|"Register / Heartbeat"| R
    RUN -->|"Execution status RPC"| ST
    RUN -.->|"Optional mTLS log delivery"| L["Control Plane log capture"]
```

Redis is provisioned by the local infrastructure alongside PostgreSQL and Kafka; the core demonstrated pipeline does not depend on Redis for scheduling or durable state.

### Design decisions

- **Separate control and execution:** orchestration is independent of Docker execution details.
- **Typed service contract:** shared Protocol Buffers define the Java–Go gRPC boundary.
- **Durable state:** PostgreSQL stores authoritative job and run state; the runner reports execution facts.
- **Dependency-aware execution:** downstream jobs wait for their prerequisites rather than running blindly.
- **Bounded resources:** runner concurrency, workspaces, log capture and event delivery have explicit limits.
- **Security at boundaries:** authenticated GitHub deliveries, validated job requests and optional authenticated HTTPS log access.

## Pipeline lifecycle

```mermaid
sequenceDiagram
    participant G as GitHub
    participant C as Control Plane
    participant R as Runner
    participant D as Docker
    participant P as PostgreSQL
    G->>C: Signed push event
    C->>C: Verify signature and normalize event
    C->>G: Inspect commit root files
    G-->>C: Repository file listing
    C->>C: Infer and validate execution plan
    C->>P: Persist run and jobs
    C->>R: Dispatch ready build job
    R->>D: Checkout revision and execute
    R->>C: Report running and terminal status
    C->>P: Persist execution result
    alt Build succeeds
        C->>R: Dispatch dependent test job
        R->>D: Execute tests
        R->>C: Report terminal status
        C->>P: Persist final state
    else Build fails
        C->>P: Record failure and block dependent execution
    end
```

For example, a repository with a supported Maven layout produces a build step followed by a test step. The local fixture demonstrates both successful and failed pipelines; the [end-to-end runbook](docs/local-development-workflow.md) explains how to inspect their persisted state.

A configured GitHub App can publish a check for each supported push, with a
run summary and links to the failed Job's logs. See [GitHub check runs](docs/architecture/github-check-runs.md).

## Technology stack

| Technology | Responsibility |
| --- | --- |
| Java 21 / Spring Boot 4.1.1 | REST ingress, domain logic, pipeline orchestration and scheduling |
| Go 1.27.1 | Runner service, concurrency and container lifecycle |
| gRPC / Protocol Buffers | Typed dispatch, registration, heartbeat and status communication |
| Docker | Isolated job execution and local infrastructure |
| PostgreSQL 16 / Flyway | Persistent metadata, execution state and versioned schema migrations |
| Kafka 4.0 | Optional best-effort job lifecycle event publication |
| Redis 7 | Provisioned supporting infrastructure |
| Maven / Go tooling | Builds and automated tests |
| GitHub Actions | Service tests, secret scanning, static analysis and project phase gates |

## Getting started

### Prerequisites

Git, Java 21, Go (see [go.mod](runner/go.mod)), Docker with Compose, and the platform-specific tools listed in the [local runbook](docs/local-development-workflow.md).

```bash
git clone https://github.com/MohamedMBG/ZeroYaml.git
cd ZeroYaml
docker compose -f infra/compose.yaml up -d postgres
```

This starts the database only. Follow the [local end-to-end workflow](docs/local-development-workflow.md) for the required environment configuration, Control Plane and Runner startup, repository connection and signed push fixture. The fixture needs no GitHub access. Keep webhook secrets and credentials outside tracked files.

The PowerShell walkthrough was tested with documented local deviations; the Linux/macOS bash walkthrough and Windows `go run` Runner startup remain unverified as recorded in that runbook.

### Automated tests

From the repository root, with Docker available:

```bash
(cd runner && go test ./...)
(cd control-plane && bash mvnw --batch-mode verify)
```

On Windows PowerShell:

```powershell
Push-Location runner
go test ./...
Pop-Location
Push-Location control-plane
.\mvnw.cmd --batch-mode verify
Pop-Location
```

For the opt-in real-container first-pipeline test, follow [automated coverage](docs/local-development-workflow.md#11-automated-coverage).

### Optional job logs

Log delivery is disabled by default. The dedicated mTLS endpoint supports bounded output capture and completion metadata. The HTTPS reader at `GET /api/v1/jobs/{jobId}/logs` requires `ZEROYAML_JOB_LOGS_READ_TOKEN`, native HTTP-server TLS and `server.forward-headers-strategy=NONE`. Proxies must connect to the Control Plane over HTTPS. Enabling delivery overrides the job container log driver with bounded `local` logging; disabling it preserves the daemon default and starts no follower.

See [Runner job logs](docs/architecture/runner-job-logs.md) for configuration, limits and ordering.

## Pipeline runs

The Control Plane records terminal outcomes and uses bounded dispatch retries.
An operator can read a versioned summary with the commit, trigger, duration and Job outcomes, or cancel a run over HTTPS after configuring credentials.
See [Pipeline orchestration](./docs/architecture/pipeline-orchestration.md#run-deadlines-cancellation-and-retries)
for API setup, deadlines, retry limits, and failure codes. The [run summary contract](./docs/architecture/pipeline-orchestration.md#run-summary-api-v1) describes the response clients can consume.

## Repository layout

```text
ZeroYAML/
|-- control-plane/       Java orchestration and persistence
|-- runner/              Go execution service and Docker sandbox
|-- proto/               Shared gRPC contracts
|-- infra/               Docker Compose infrastructure
|-- docs/architecture/   Design decisions and service contracts
|-- .github/workflows/   CI and repository automation
```

## Project status

| Phase | Status |
| --- | --- |
| 1 — Foundation & core runtime | Complete |
| 2 — GitHub integration & first end-to-end pipeline | Complete |
| 3 — Pipeline lifecycle & job orchestration | Complete |
| 4 — Developer feedback, logs & artifacts | Active |
| 5–7 | Planned; gated by completion of Phase 4 |

The [project progress log](docs/project-progress.md) records completed work and the current phase gate.

## Documentation

- [Developer guide](DEVELOPER_GUIDE.md)
- [Local end-to-end development workflow](docs/local-development-workflow.md)
- [Execution model](docs/architecture/execution-model.md)
- [Pipeline orchestration](docs/architecture/pipeline-orchestration.md)
- [Runner execution sandbox](docs/architecture/runner-execution-sandbox.md)
- [Job lifecycle events](docs/architecture/job-lifecycle-events.md)
- [Project progress](docs/project-progress.md)

## Contributing

Read the [developer guide](DEVELOPER_GUIDE.md) and [working agreement](AGENTS.md) before opening a change. Contributions follow the active phase, reference a tracked issue, update the progress log and pass the repository checks before merge.

## Job artifacts

Jobs can publish the workspace `artifacts/` directory as a retained, run-scoped
tar download. Capture is opt-in and uses the existing mTLS output listener. See
[Job artifacts](docs/architecture/job-artifacts.md) for enablement, quotas,
retention, download authentication, and verification.
