package io.zeroyaml.controlplane.orchestration;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import jakarta.annotation.PreDestroy;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;
import org.springframework.scheduling.annotation.Scheduled;

import io.zeroyaml.controlplane.connection.RepositoryConnectionLookup;
import io.zeroyaml.controlplane.domain.event.RepositoryPushEvent;
import io.zeroyaml.controlplane.domain.job.JobId;
import io.zeroyaml.controlplane.domain.job.RepositoryReference;
import io.zeroyaml.controlplane.domain.pipeline.PipelineId;
import io.zeroyaml.controlplane.domain.pipeline.PipelineTrigger;
import io.zeroyaml.controlplane.domain.pipeline.inference.PipelineInference;
import io.zeroyaml.controlplane.domain.pipeline.inference.PipelineInferrer;
import io.zeroyaml.controlplane.domain.pipeline.inference.RepositorySnapshot;
import io.zeroyaml.controlplane.execution.InvalidExecutionPlanException;
import io.zeroyaml.controlplane.execution.JobCompletionListener;
import io.zeroyaml.controlplane.execution.PipelineJobCreation;
import io.zeroyaml.controlplane.execution.PipelineJobCreationService;
import io.zeroyaml.controlplane.orchestration.GitHubCheckRuns.PreflightOutcome;

/**
 * Joins a verified push to pipeline execution: connected repository, root file
 * listing, inference, Job creation, and dispatch of every ready step. A committed
 * terminal Job status dispatches the steps it made ready.
 *
 * <p>All of that work runs on one worker thread with a bounded queue. The
 * webhook answers without waiting for GitHub or the Runner, a status report
 * never waits for the next dispatch, and pushes and step completions for the
 * same pipeline cannot interleave. When the queue is full, a push is refused so
 * the webhook can answer {@code 503}; a lost step completion is logged, and a
 * redelivery of the push resumes the pipeline, because every step is
 * reconciled against its recorded state.</p>
 */
@Component
class PipelineOrchestrator implements RepositoryPushEventHandler, JobCompletionListener {

	static final int QUEUE_CAPACITY = 64;

	private static final Logger log = LoggerFactory.getLogger(PipelineOrchestrator.class);

	private final RepositoryConnectionLookup connections;
	private final RepositorySource source;
	private final PipelineJobCreationService jobCreation;
	private final PipelineProgression progression;
	private final GitHubCheckRuns checks;
	private final ExecutorService worker;
	private final PipelineInferrer inferrer = new PipelineInferrer();
	private final AtomicBoolean retryQueued = new AtomicBoolean();
	private final LinkedHashMap<String, RateLimitedPush> rateLimitedPushes = new LinkedHashMap<>();
	private final Clock clock;

	@Autowired
	PipelineOrchestrator(
			RepositoryConnectionLookup connections,
			RepositorySource source,
			PipelineJobCreationService jobCreation,
			PipelineProgression progression,
			GitHubCheckRuns checks
	) {
		this(connections, source, jobCreation, progression, checks, newWorker(), Clock.systemUTC());
	}

	@Scheduled(fixedDelay = 5000)
	void retryQueued() {
		if (!retryQueued.compareAndSet(false, true)) {
			return;
		}
		try {
			worker.execute(() -> {
				try {
					runLogged("queued job retry", () -> { retryRateLimited(); progression.retryQueued(); });
				} finally {
					retryQueued.set(false);
				}
			});
		} catch (RejectedExecutionException ex) {
			retryQueued.set(false);
		}
	}

	PipelineOrchestrator(RepositoryConnectionLookup connections, RepositorySource source,
			PipelineJobCreationService jobCreation, PipelineProgression progression, GitHubCheckRuns checks,
			ExecutorService worker, Clock clock) {
		this.checks = Objects.requireNonNull(checks, "checks must not be null");
		this.connections = Objects.requireNonNull(connections, "connections must not be null");
		this.source = Objects.requireNonNull(source, "source must not be null");
		this.jobCreation = Objects.requireNonNull(jobCreation, "jobCreation must not be null");
		this.progression = Objects.requireNonNull(progression, "progression must not be null");
		this.worker = Objects.requireNonNull(worker, "worker must not be null");
		this.clock = Objects.requireNonNull(clock, "clock must not be null");
	}

	@Override
	public void handle(RepositoryPushEvent event) {
		Objects.requireNonNull(event, "event must not be null");
		worker.execute(() -> runLogged("push delivery " + event.deliveryId(), () -> process(event, 0, null)));
	}

	@Override
	public void jobCompleted(JobId jobId) {
		Objects.requireNonNull(jobId, "jobId must not be null");
		try {
			worker.execute(() -> runLogged("completion of job " + jobId.value(), () -> progression.advanceAfter(jobId)));
		}
		catch (RejectedExecutionException ex) {
			log.error("The steps after job {} were not scheduled because pipeline work is {}; "
					+ "redeliver the push to resume the pipeline", jobId.value(),
					worker.isShutdown() ? "shutting down" : "at capacity");
		}
	}

	/** Queues prompt reconciliation. The scheduled scan recovers a missed notification. */
	void reconcileRun(PipelineId pipelineId, RepositoryReference source) {
		try {
			worker.execute(() -> runLogged("run " + pipelineId.value(), () -> progression.advance(pipelineId, source)));
		} catch (RejectedExecutionException ex) {
			log.debug("Pipeline {} stop request will be reconciled by the scheduled scan", pipelineId.value());
		}
	}

	@PreDestroy
	void shutdown() throws InterruptedException {
		worker.shutdown();
		if (!worker.awaitTermination(10, TimeUnit.SECONDS)) {
			log.warn("Pipeline work did not stop within 10s of shutdown");
		}
	}

	private void retryRateLimited() {
		var due = rateLimitedPushes.values().stream().filter(push -> !push.retryAt().isAfter(clock.instant())).toList();
		for (var push : due) {
			var deliveryId = push.event().deliveryId();
			rateLimitedPushes.remove(deliveryId);
			runLogged("push delivery " + deliveryId, () -> process(push.event(), push.attempt(), push.check()));
		}
	}

	/** Once a check is recorded, every way out leaves it with a run, a scheduled retry, or a final outcome. */
	private void process(RepositoryPushEvent event, int attempt, UUID recordedCheck) {
		var check = recordedCheck;
		try {
			if (!accepts(event)) {
				// The connection can change while a rate-limited push waits for its retry.
				checks.finishPreflight(check, PreflightOutcome.INSPECTION_FAILED);
				return;
			}
			if (check == null) {
				check = checks.record(event);
			}
			startPipeline(event, attempt, check);
		}
		catch (RuntimeException ex) {
			checks.finishPreflight(check, PreflightOutcome.INTERNAL_ERROR);
			throw ex;
		}
	}

	private boolean accepts(RepositoryPushEvent event) {
		var repository = event.repository();
		var connection = connections.find(repository);
		if (connection.isEmpty()) {
			log.info("Push delivery {} for {} is ignored: the repository is not connected",
					event.deliveryId(), repository.fullName());
			return false;
		}
		if (!connection.get().status().acceptsEvents()) {
			log.info("Push delivery {} for {} is ignored: the connection is {}",
					event.deliveryId(), repository.fullName(), connection.get().status());
			return false;
		}
		return true;
	}

	private void startPipeline(RepositoryPushEvent event, int attempt, UUID check) {
		var repository = event.repository();
		var reference = new RepositoryReference(source.location(repository), event.commitSha().value());
		final RepositorySnapshot snapshot;
		try {
			snapshot = source.rootSnapshot(repository, event.commitSha());
		}
		catch (RepositoryRateLimitedException ex) {
			if (attempt < 2 && ex.retryAfter().compareTo(Duration.ofHours(12)) <= 0
					&& (rateLimitedPushes.containsKey(event.deliveryId()) || rateLimitedPushes.size() < QUEUE_CAPACITY)) {
				var delay = ex.retryAfter().multipliedBy(1L << attempt);
				checks.awaitRetry(check, delay);
				rateLimitedPushes.put(event.deliveryId(), new RateLimitedPush(event, check, attempt + 1, clock.instant().plus(delay)));
				log.warn("Push delivery {} was rate limited; a retry is scheduled", event.deliveryId());
			} else {
				log.warn("Push delivery {} was rate limited and cannot be retried automatically; redeliver it later", event.deliveryId());
				checks.finishPreflight(check, PreflightOutcome.RATE_LIMITED);
			}
			return;
		}
		catch (RepositorySnapshotUnavailableException ex) {
			log.warn("No pipeline for push delivery {} of {} at {}: {}",
					event.deliveryId(), repository.fullName(), event.commitSha().value(), ex.getMessage());
			checks.finishPreflight(check, PreflightOutcome.INSPECTION_FAILED);
			return;
		}

		switch (inferrer.infer(reference, snapshot)) {
			case PipelineInference.Inferred inferred -> {
				var pipeline = inferred.pipeline();
				checks.link(check, pipeline);
				final PipelineJobCreation creation;
				try {
					creation = jobCreation.createJobs(pipeline, PipelineTrigger.GITHUB_PUSH);
				}
				catch (InvalidExecutionPlanException ex) {
					log.warn("Rejected execution plan for push delivery {} of {} at {}: {}",
							event.deliveryId(), repository.fullName(), event.commitSha().value(), ex.getMessage());
					checks.finishPreflight(check, PreflightOutcome.INVALID_PLAN);
					return;
				}
				log.info("Push delivery {} of {} at {} maps to pipeline {} with {} steps",
						event.deliveryId(), repository.fullName(), event.commitSha().value(),
						pipeline.id().value(), creation.jobs().size());
				progression.advance(pipeline.id(), pipeline.source());
			}
			case PipelineInference.Unsupported unsupported -> {
				log.info("No pipeline for push delivery {} of {} at {}: {}",
						event.deliveryId(), repository.fullName(), event.commitSha().value(), unsupported.reason());
				checks.finishPreflight(check, PreflightOutcome.UNSUPPORTED);
			}
			case PipelineInference.Ambiguous ambiguous -> {
				log.info("No pipeline for push delivery {} of {} at {}: several build files are present {}",
						event.deliveryId(), repository.fullName(), event.commitSha().value(), ambiguous.candidates());
				checks.finishPreflight(check, PreflightOutcome.AMBIGUOUS);
			}
		}
	}

	private record RateLimitedPush(RepositoryPushEvent event, UUID check, int attempt, Instant retryAt) { }

	private static void runLogged(String work, Runnable task) {
		try {
			task.run();
		}
		catch (RuntimeException ex) {
			// The worker must survive one failed task; the failure is reported, not hidden.
			log.error("Pipeline work for {} failed", work, ex);
		}
	}

	private static ExecutorService newWorker() {
		return new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(QUEUE_CAPACITY),
				runnable -> {
					var thread = new Thread(runnable, "pipeline-orchestrator");
					thread.setDaemon(true);
					return thread;
				},
				new ThreadPoolExecutor.AbortPolicy());
	}
}
