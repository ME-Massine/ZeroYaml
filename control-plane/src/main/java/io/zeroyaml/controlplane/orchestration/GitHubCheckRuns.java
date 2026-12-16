package io.zeroyaml.controlplane.orchestration;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.Deque;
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

import io.zeroyaml.controlplane.domain.event.RepositoryPushEvent;
import io.zeroyaml.controlplane.domain.job.JobStatus;
import io.zeroyaml.controlplane.domain.pipeline.Pipeline;
import io.zeroyaml.controlplane.domain.repository.RepositoryIdentity;

/** Publishes check runs independently of webhook responses, dispatch, and Runner status reports. */
@Component
class GitHubCheckRuns {

	private static final Logger log = LoggerFactory.getLogger(GitHubCheckRuns.class);
	private static final int BATCH_SIZE = 8;
	private static final int MAX_FAILURES = 8;
	private static final int MAX_UNWRITTEN_DECISIONS = 128;
	// Longer than the one minute a publication can take, so only a stopped publisher loses its claim.
	private static final int CLAIM_SECONDS = 120;
	// Pending push work and unwritten decisions live in one JVM's memory. A check with neither a run nor an
	// outcome this long after its last scheduled attempt was lost to a restart, so it must not stay queued.
	private static final long DECISION_GRACE_SECONDS = 900;
	// QUEUED means no run exists yet. It differs from a PENDING run, whose details link still has to be published.
	private static final String DESIRED_STATE = "COALESCE(r.status, c.preflight_outcome, 'QUEUED')";

	private final JdbcClient jdbc;
	private final PipelineRunLifecycle runs;
	private final CheckPublisher client;
	private final Clock clock;
	private final Deque<Decision> unwritten = new ArrayDeque<>();
	private volatile Instant pausedUntil = Instant.MIN;
	private ScheduledExecutorService worker;

	GitHubCheckRuns(JdbcClient jdbc, PipelineRunLifecycle runs, CheckPublisher client, Clock clock) {
		this.jdbc = jdbc;
		this.runs = runs;
		this.client = client;
		this.clock = clock;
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

	/**
	 * Returns the same identity for every delivery of this trigger, or null when publication is disabled.
	 * The identity is derived from the trigger, so later decisions can refer to a row that is still unwritten.
	 */
	UUID record(RepositoryPushEvent event) {
		if (!client.enabled()) {
			return null;
		}
		var repository = event.repository();
		var revision = event.commitSha().value();
		var id = UUID.nameUUIDFromBytes(String.join("/", repository.owner(), repository.name(), revision, event.deliveryId())
				.getBytes(StandardCharsets.UTF_8));
		recordDecision(id, () -> jdbc.sql("""
				INSERT INTO github_check_run (id, owner, repository, revision, delivery_id, decide_by)
				VALUES (:id, :owner, :repository, :revision, :delivery, clock_timestamp() + make_interval(secs => :grace))
				ON CONFLICT (id) DO UPDATE SET publication_failures = 0, next_attempt_at = CURRENT_TIMESTAMP
				WHERE github_check_run.publication_failures >= :limit
				""").param("id", id).param("owner", repository.owner()).param("repository", repository.name())
				.param("revision", revision).param("delivery", event.deliveryId()).param("limit", MAX_FAILURES)
				.param("grace", DECISION_GRACE_SECONDS).update());
		return id;
	}

	/** Extends the decision deadline past a retry that only this JVM's memory holds. */
	void awaitRetry(UUID id, Duration delay) {
		if (id != null) {
			recordDecision(id, () -> jdbc.sql("""
					UPDATE github_check_run SET decide_by = clock_timestamp() + make_interval(secs => :seconds)
					WHERE id = :id AND preflight_outcome IS NULL
					""").param("seconds", delay.toSeconds() + DECISION_GRACE_SECONDS).param("id", id).update());
		}
	}

	/** Records the plan identity before Jobs enter the durable run, so publication can resume after a restart. */
	void link(UUID id, Pipeline plan) {
		if (id != null) {
			recordDecision(id, () -> jdbc.sql("""
					UPDATE github_check_run SET pipeline_id = :pipeline, repository_location = :location, settled = FALSE
					WHERE id = :id AND NOT EXISTS (
					    SELECT 1 FROM pipeline_run r WHERE r.pipeline_id = github_check_run.pipeline_id
					    AND r.repository_location = github_check_run.repository_location AND r.revision = github_check_run.revision
					)
					""").param("pipeline", plan.id().value()).param("location", plan.source().location().toString())
					.param("id", id).update());
		}
	}

	void finishPreflight(UUID id, PreflightOutcome outcome) {
		if (id != null) {
			recordDecision(id, () -> jdbc.sql("""
					UPDATE github_check_run SET preflight_outcome = :outcome, settled = FALSE
					WHERE id = :id AND preflight_outcome IS DISTINCT FROM :outcome AND NOT EXISTS (
					    SELECT 1 FROM pipeline_run r WHERE r.pipeline_id = github_check_run.pipeline_id
					    AND r.repository_location = github_check_run.repository_location AND r.revision = github_check_run.revision
					)
					""").param("outcome", outcome.name()).param("id", id).update());
		}
	}

	/** Writes in decision order. A failed write stays queued for the publisher, so the pipeline never waits for it. */
	private void recordDecision(UUID id, Runnable write) {
		synchronized (unwritten) {
			unwritten.add(new Decision(id, write));
			writeDecisions();
			if (unwritten.size() > MAX_UNWRITTEN_DECISIONS) {
				unwritten.removeLast();
				log.error("Dropped the decision for GitHub check {}; redeliver the push to resume it", id);
			}
		}
	}

	private void writeDecisions() {
		synchronized (unwritten) {
			while (!unwritten.isEmpty()) {
				var decision = unwritten.getFirst();
				try {
					decision.write().run();
				} catch (DataAccessException ex) {
					log.warn("Could not record the decision for GitHub check {} ({}); it will be retried",
							decision.check(), ex.getClass().getSimpleName());
					return;
				}
				unwritten.removeFirst();
			}
		}
	}

	void publishBatch() {
		try {
			writeDecisions();
			finishAbandoned();
			for (var i = 0; i < BATCH_SIZE && !Thread.currentThread().isInterrupted(); i++) {
				if (clock.instant().isBefore(pausedUntil) || !publishNext()) {
					break;
				}
			}
		} catch (RuntimeException ex) {
			log.error("GitHub check reconciliation failed ({})", ex.getClass().getSimpleName());
		}
	}

	/** A later plan or outcome for the same delivery still replaces this failure. */
	private void finishAbandoned() {
		var abandoned = jdbc.sql("""
				UPDATE github_check_run c SET preflight_outcome = 'INTERNAL_ERROR'
				WHERE NOT c.settled AND c.preflight_outcome IS NULL AND c.decide_by < CURRENT_TIMESTAMP
				AND NOT EXISTS (
				    SELECT 1 FROM pipeline_run r WHERE r.pipeline_id = c.pipeline_id
				    AND r.repository_location = c.repository_location AND r.revision = c.revision
				)
				""").update();
		if (abandoned > 0) {
			log.warn("{} GitHub check(s) lost their pending push work, likely to a restart; redeliver those pushes", abandoned);
		}
	}

	/** Claims one check by moving its next attempt, so no transaction or lock is held during the GitHub call. */
	private Optional<Check> claimNext() {
		return jdbc.sql("""
				WITH next AS (
				    SELECT c.id, r.id AS run_id, %s AS desired
				    FROM github_check_run c
				    LEFT JOIN pipeline_run r ON r.pipeline_id = c.pipeline_id
				        AND r.repository_location = c.repository_location AND r.revision = c.revision
				    WHERE NOT c.settled AND c.next_attempt_at <= CURRENT_TIMESTAMP
				      AND c.publication_failures < :limit
				      AND (c.remote_id IS NULL OR c.published_state IS DISTINCT FROM %s)
				    ORDER BY c.next_attempt_at, c.id
				    LIMIT 1 FOR UPDATE OF c SKIP LOCKED
				)
				UPDATE github_check_run c SET next_attempt_at = clock_timestamp() + make_interval(secs => :claim)
				FROM next WHERE c.id = next.id
				RETURNING c.id, c.owner, c.repository, c.revision, c.remote_id, next.run_id, c.pipeline_id,
				          c.preflight_outcome, c.publication_failures, next.desired
				""".formatted(DESIRED_STATE, DESIRED_STATE)).param("limit", MAX_FAILURES).param("claim", CLAIM_SECONDS)
				.query((row, number) -> new Check(
						row.getObject("id", UUID.class), RepositoryIdentity.github(row.getString("owner"), row.getString("repository")),
						row.getString("revision"), row.getObject("remote_id", Long.class), row.getObject("run_id", Long.class),
						row.getObject("pipeline_id", UUID.class), row.getString("preflight_outcome"),
						row.getInt("publication_failures"), row.getString("desired"))).optional();
	}

	private boolean publishNext() {
		var next = claimNext();
		if (next.isEmpty()) {
			return false;
		}
		var check = next.get();
		try {
			if (check.remoteId() == null) {
				var remote = client.findOrCreate(check.repository(), check.revision(), check.id(),
						"ZeroYAML queued this GitHub push.");
				jdbc.sql("""
						UPDATE github_check_run SET remote_id = :remote, published_state = 'QUEUED',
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
		} catch (CheckPublicationException ex) {
			var delay = ex.retryAfter().toSeconds();
			if (ex.rateLimited()) {
				// The limit covers the installation token, so every other check would be refused as well.
				pausedUntil = clock.instant().plus(ex.retryAfter());
				log.warn("GitHub check publication is paused for {}s: {}", delay, ex.getMessage());
			} else {
				delay = Math.max(delay, Math.min(3600, 60L << check.failures()));
				log.warn("Cannot publish GitHub check {} (attempt {} of {}): {}",
						check.id(), check.failures() + 1, MAX_FAILURES, ex.getMessage());
			}
			jdbc.sql("""
					UPDATE github_check_run SET publication_failures = publication_failures + :failures,
					    next_attempt_at = clock_timestamp() + make_interval(secs => :delay)
					WHERE id = :id
					""").param("failures", ex.rateLimited() ? 0 : 1).param("delay", delay).param("id", check.id()).update();
		}
		return true;
	}

	private Map<String, Object> payload(Check check) {
		var body = new LinkedHashMap<String, Object>();
		var conclusion = switch (check.desired()) {
			case "QUEUED", "PENDING", "RUNNING" -> null;
			case "SUCCEEDED" -> "success";
			case "CANCELLED" -> "cancelled";
			// GitHub accepts a skipped check as passed, so conflicting build files must fail instead.
			case "UNSUPPORTED" -> "skipped";
			default -> "failure";
		};
		var title = switch (check.desired()) {
			case "QUEUED", "PENDING" -> "Pipeline pending";
			case "RUNNING" -> "Pipeline running";
			case "SUCCEEDED" -> "Pipeline succeeded";
			case "CANCELLED" -> "Pipeline cancelled";
			case "UNSUPPORTED" -> "Pipeline skipped";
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
			case "INTERNAL_ERROR" -> "ZeroYAML could not start the pipeline because of an internal error. Redeliver the push to try again.";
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

	enum PreflightOutcome { UNSUPPORTED, AMBIGUOUS, INVALID_PLAN, INSPECTION_FAILED, RATE_LIMITED, INTERNAL_ERROR }

	private record Decision(UUID check, Runnable write) { }

	private record Check(UUID id, RepositoryIdentity repository, String revision, Long remoteId, Long runId,
			UUID pipelineId, String preflight, int failures, String desired) { }
}
