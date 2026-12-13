package io.zeroyaml.controlplane.orchestration;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import io.zeroyaml.controlplane.domain.event.RepositoryPushEvent;
import io.zeroyaml.controlplane.domain.job.JobStatus;
import io.zeroyaml.controlplane.domain.pipeline.Pipeline;
import io.zeroyaml.controlplane.domain.repository.RepositoryIdentity;
import io.zeroyaml.controlplane.github.repository.GitHubChecksClient;
import io.zeroyaml.controlplane.github.repository.GitHubChecksClient.PublicationException;

/** Publishes check runs independently of webhook responses, dispatch, and Runner status reports. */
@Component
class GitHubCheckRuns {

	private static final Logger log = LoggerFactory.getLogger(GitHubCheckRuns.class);
	private static final int BATCH_SIZE = 8;
	private static final int MAX_FAILURES = 8;
	private static final String DESIRED_STATE = """
			COALESCE(CASE WHEN c.preflight_outcome IS NULL OR r.completed_at IS NOT NULL
			              THEN r.status END, c.preflight_outcome, 'PENDING')
			""";

	private final JdbcClient jdbc;
	private final TransactionTemplate transactions;
	private final PipelineRunLifecycle runs;
	private final GitHubChecksClient client;
	private ScheduledExecutorService worker;

	GitHubCheckRuns(JdbcClient jdbc, TransactionTemplate transactions, PipelineRunLifecycle runs, GitHubChecksClient client) {
		this.jdbc = jdbc;
		this.transactions = transactions;
		this.runs = runs;
		this.client = client;
	}

	@PostConstruct
	void startPublishing() {
		if (client.enabled()) {
			worker = Executors.newSingleThreadScheduledExecutor(runnable -> {
				var thread = new Thread(runnable, "github-check-publisher");
				thread.setDaemon(true);
				return thread;
			});
			worker.scheduleWithFixedDelay(this::publishBatch, 0, 5, TimeUnit.SECONDS);
		}
	}

	@PreDestroy
	void stopPublishing() {
		if (worker != null) {
			worker.shutdownNow();
		}
	}

	/** Returns the same durable identity for every delivery of this trigger. */
	UUID record(RepositoryPushEvent event) {
		if (!client.enabled()) {
			return null;
		}
		var repository = event.repository();
		try {
			jdbc.sql("""
					INSERT INTO github_check_run (id, owner, repository, revision, delivery_id)
					VALUES (:id, :owner, :repository, :revision, :delivery)
					ON CONFLICT (owner, repository, revision, delivery_id) DO NOTHING
					""").param("id", UUID.randomUUID()).param("owner", repository.owner()).param("repository", repository.name())
					.param("revision", event.commitSha().value()).param("delivery", event.deliveryId()).update();
			var id = jdbc.sql("""
					SELECT id FROM github_check_run
					WHERE owner = :owner AND repository = :repository AND revision = :revision AND delivery_id = :delivery
					""").param("owner", repository.owner()).param("repository", repository.name())
					.param("revision", event.commitSha().value()).param("delivery", event.deliveryId()).query(UUID.class).single();
			jdbc.sql("""
					UPDATE github_check_run SET publication_failures = 0, next_attempt_at = CURRENT_TIMESTAMP
					WHERE id = :id AND publication_failures >= :limit
					""").param("id", id).param("limit", MAX_FAILURES).update();
			return id;
		} catch (DataAccessException ex) {
			log.warn("Could not record a GitHub check for delivery {} ({})", event.deliveryId(), ex.getClass().getSimpleName());
			return null;
		}
	}

	/** Records the plan identity before Jobs enter the durable run, so publication can resume after a restart. */
	void link(UUID id, Pipeline plan) {
		if (id != null) {
			recordDecision(id, jdbc.sql("""
					UPDATE github_check_run SET pipeline_id = :pipeline, repository_location = :location, settled = FALSE
					WHERE id = :id AND NOT EXISTS (
					    SELECT 1 FROM pipeline_run r WHERE r.pipeline_id = github_check_run.pipeline_id
					    AND r.repository_location = github_check_run.repository_location AND r.revision = github_check_run.revision
					)
					""").param("pipeline", plan.id().value()).param("location", plan.source().location().toString()));
		}
	}

	void finishPreflight(UUID id, PreflightOutcome outcome) {
		if (id != null) {
			recordDecision(id, jdbc.sql("""
					UPDATE github_check_run SET preflight_outcome = :outcome, settled = FALSE
					WHERE id = :id AND preflight_outcome IS DISTINCT FROM :outcome AND NOT EXISTS (
					    SELECT 1 FROM pipeline_run r WHERE r.pipeline_id = github_check_run.pipeline_id
					    AND r.repository_location = github_check_run.repository_location AND r.revision = github_check_run.revision
					)
					""").param("outcome", outcome.name()));
		}
	}

	private void recordDecision(UUID id, JdbcClient.StatementSpec statement) {
		try {
			statement.param("id", id).update();
		} catch (DataAccessException ex) {
			log.warn("Could not record the decision for GitHub check {} ({})", id, ex.getClass().getSimpleName());
		}
	}

	void publishBatch() {
		try {
			for (var i = 0; i < BATCH_SIZE && !Thread.currentThread().isInterrupted(); i++) {
				if (!Boolean.TRUE.equals(transactions.execute(transaction -> publishNext()))) {
					break;
				}
			}
		} catch (RuntimeException ex) {
			log.error("GitHub check reconciliation failed ({})", ex.getClass().getSimpleName());
		}
	}

	private Optional<Check> nextCheck(UUID id) {
		return jdbc.sql("""
				SELECT c.id, c.owner, c.repository, c.revision, c.remote_id, r.id AS run_id, c.pipeline_id,
				       c.preflight_outcome, c.publication_failures, %s AS desired
				FROM github_check_run c
				LEFT JOIN pipeline_run r ON r.pipeline_id = c.pipeline_id
				    AND r.repository_location = c.repository_location AND r.revision = c.revision
				WHERE NOT c.settled AND c.next_attempt_at <= CURRENT_TIMESTAMP
				  AND c.publication_failures < :limit
				  AND (CAST(:id AS UUID) IS NULL OR c.id = :id)
				  AND (c.remote_id IS NULL OR c.published_state IS DISTINCT FROM %s)
				ORDER BY c.next_attempt_at, c.id
				LIMIT 1
				""".formatted(DESIRED_STATE, DESIRED_STATE)).param("id", id).param("limit", MAX_FAILURES)
				.query((row, number) -> new Check(
						row.getObject("id", UUID.class), RepositoryIdentity.github(row.getString("owner"), row.getString("repository")),
						row.getString("revision"), row.getObject("remote_id", Long.class), row.getObject("run_id", Long.class),
						row.getObject("pipeline_id", UUID.class), row.getString("preflight_outcome"),
						row.getInt("publication_failures"), row.getString("desired"))).optional();
	}

	private boolean publishNext() {
		var candidate = nextCheck(null);
		if (candidate.isEmpty()) {
			return false;
		}
		var id = candidate.get().id();
		// Serialize publishers without holding the row lock while a push records its plan or outcome.
		var locked = jdbc.sql("SELECT pg_try_advisory_xact_lock(hashtextextended(CAST(:id AS text), 177))")
				.param("id", id).query(Boolean.class).single();
		if (!locked) {
			return false;
		}
		var next = nextCheck(id);
		if (next.isEmpty()) {
			return true;
		}
		var check = next.get();
		try {
			if (check.remoteId() == null) {
				var remote = client.findOrCreate(check.repository(), check.revision(), check.id(),
						"ZeroYAML queued this GitHub push.");
				jdbc.sql("""
						UPDATE github_check_run SET remote_id = :remote, published_state = 'PENDING',
						    publication_failures = 0, next_attempt_at = CURRENT_TIMESTAMP WHERE id = :id
						""").param("remote", remote).param("id", check.id()).update();
			} else {
				var payload = payload(check);
				client.update(check.repository(), check.remoteId(), payload);
				// An inspection decision or plan can change while the GitHub request is in flight.
				jdbc.sql("""
						UPDATE github_check_run SET published_state = :published, publication_failures = 0,
						    settled = :terminal AND pipeline_id IS NOT DISTINCT FROM :pipeline
						        AND preflight_outcome IS NOT DISTINCT FROM :preflight,
						    next_attempt_at = CURRENT_TIMESTAMP
						WHERE id = :id
						""").param("published", check.desired()).param("terminal", payload.containsKey("conclusion")
								&& (check.runId() != null || check.pipelineId() == null))
						.param("pipeline", check.pipelineId()).param("preflight", check.preflight())
						.param("id", check.id()).update();
			}
		} catch (PublicationException ex) {
			var delay = Math.max(ex.retrySeconds(), Math.min(3600, 60L << check.failures()));
			jdbc.sql("""
					UPDATE github_check_run SET publication_failures = publication_failures + 1,
					    next_attempt_at = CURRENT_TIMESTAMP + make_interval(secs => :delay)
					WHERE id = :id
					""").param("delay", delay).param("id", check.id()).update();
			log.warn("Cannot publish GitHub check {} (attempt {} of {}): {}",
					check.id(), check.failures() + 1, MAX_FAILURES, ex.getMessage());
		}
		return true;
	}

	private Map<String, Object> payload(Check check) {
		var body = new LinkedHashMap<String, Object>();
		var conclusion = switch (check.desired()) {
			case "PENDING", "RUNNING" -> null;
			case "SUCCEEDED" -> "success";
			case "CANCELLED" -> "cancelled";
			case "UNSUPPORTED", "AMBIGUOUS" -> "skipped";
			default -> "failure";
		};
		var title = switch (check.desired()) {
			case "PENDING" -> "Pipeline pending";
			case "RUNNING" -> "Pipeline running";
			case "SUCCEEDED" -> "Pipeline succeeded";
			case "CANCELLED" -> "Pipeline cancelled";
			case "UNSUPPORTED", "AMBIGUOUS" -> "Pipeline skipped";
			default -> "Pipeline failed";
		};
		body.put("status", conclusion != null ? "completed" : check.desired().equals("RUNNING") ? "in_progress" : "queued");
		if (conclusion != null) {
			body.put("conclusion", conclusion);
		}
		var summary = switch (check.desired()) {
			case "UNSUPPORTED" -> "ZeroYAML found no supported build file for this commit.";
			case "AMBIGUOUS" -> "ZeroYAML found conflicting build files and could not choose a pipeline.";
			case "INVALID_PLAN" -> "ZeroYAML rejected the inferred execution plan.";
			case "INSPECTION_FAILED" -> "ZeroYAML could not read the commit's root files. Verify repository access and redeliver the push.";
			case "RATE_LIMITED" -> "GitHub rate limited repository inspection. Redeliver the push after the limit resets.";
			case "FAILED" -> failureDetails(check.runId());
			default -> title + ".";
		};
		if (check.runId() != null) {
			body.put("details_url", client.detailsUrl("/api/v1/pipeline-runs/" + check.runId()));
		}
		body.put("output", Map.of("title", title, "summary", summary));
		return body;
	}

	private String failureDetails(long runId) {
		var run = runs.summary(runId).orElseThrow();
		var summary = new StringBuilder("Pipeline failed");
		appendCode(summary, run.failureCode());
		summary.append('.');
		var job = run.jobs().stream().filter(step -> step.status() == JobStatus.FAILED).findFirst()
				.or(() -> run.jobs().stream().filter(step -> step.status() == JobStatus.CANCELLED
						&& step.failureCode() != null).findFirst());
		job.ifPresent(step -> {
			summary.append("\n\nJob `").append(step.stepName()).append('`');
			appendCode(summary, step.failureCode());
			if (step.exitCode() != null) {
				summary.append(", exit code ").append(step.exitCode());
			}
			summary.append(". [Job logs](<").append(client.detailsUrl("/api/v1/jobs/" + step.id() + "/logs")).append(">).");
		});
		return summary.toString();
	}

	private static void appendCode(StringBuilder summary, String code) {
		if (code != null && code.matches("[A-Z0-9_]{1,64}")) {
			summary.append(" (`").append(code).append("`)");
		}
	}

	enum PreflightOutcome { UNSUPPORTED, AMBIGUOUS, INVALID_PLAN, INSPECTION_FAILED, RATE_LIMITED }

	private record Check(UUID id, RepositoryIdentity repository, String revision, Long remoteId, Long runId,
			UUID pipelineId, String preflight, int failures, String desired) { }
}
