package io.zeroyaml.controlplane.orchestration;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.BiConsumer;
import java.util.function.Supplier;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import io.zeroyaml.controlplane.domain.job.Job;
import io.zeroyaml.controlplane.domain.job.JobFailure;
import io.zeroyaml.controlplane.domain.job.JobId;
import io.zeroyaml.controlplane.domain.job.JobStatus;
import io.zeroyaml.controlplane.domain.job.RepositoryReference;
import io.zeroyaml.controlplane.domain.job.RunnerAssignment;
import io.zeroyaml.controlplane.domain.pipeline.PipelineId;
import io.zeroyaml.controlplane.domain.pipeline.PipelineStatus;
import io.zeroyaml.controlplane.execution.JobStore;
import io.zeroyaml.controlplane.orchestration.PipelineRunStore.Dispatch;
import io.zeroyaml.controlplane.orchestration.PipelineRunStore.Run;
import io.zeroyaml.controlplane.orchestration.PipelineRunStore.StopReason;
import io.zeroyaml.controlplane.runner.RunnerClient;

/**
 * Owns persisted run outcomes, stop requests and the budget for dispatch attempts.
 * The run row serializes dispatch claims with stop requests. Runner calls happen
 * outside that transaction so the Runner can report status while it answers.
 */
@Service
class PipelineRunLifecycle {

	private static final Logger log = LoggerFactory.getLogger(PipelineRunLifecycle.class);
	private static final Duration CLEANUP_GRACE = Duration.ofMinutes(1);

	private final PipelineRunStore runs;
	private final JobStore jobs;
	private final RunnerClient runner;
	private final PipelineRunProperties policy;
	private final Clock clock;
	private final PipelineJobCancellation cancellations;
	private long cursor;

	/** Test seam for synchronous delivery while preserving production's bounded worker. */
	PipelineRunLifecycle(PipelineRunStore runs, JobStore jobs, RunnerClient runner,
			PipelineRunProperties policy, Clock clock) {
		this(runs, jobs, runner, policy, clock, new PipelineJobCancellation(jobs, runner, clock, Runnable::run));
	}

	@org.springframework.beans.factory.annotation.Autowired
	PipelineRunLifecycle(PipelineRunStore runs, JobStore jobs, RunnerClient runner,
			PipelineRunProperties policy, Clock clock, PipelineJobCancellation cancellations) {
		this.runs = runs;
		this.jobs = jobs;
		this.runner = runner;
		this.policy = policy;
		this.clock = clock;
		this.cancellations = cancellations;
	}

	Optional<Run> find(long runId) {
		return runs.find(runId);
	}

	Optional<PipelineRunSummary> summary(long runId) {
		return runs.summary(runId, clock.instant());
	}

	/** Records an idempotent stop request. The worker reconciles it even after a restart. */
	Optional<CancelResult> cancel(long runId) {
		return runs.locked(runId, run -> {
			var view = recordOutcome(run);
			if (view.status().isTerminal()) {
				return CancelResult.FINISHED;
			}
			if (run.stopReason() == null) {
				var reason = runDeadline(run).isAfter(clock.instant()) ? StopReason.USER_CANCELLED : StopReason.RUN_TIMEOUT;
				runs.requestStop(run.id(), reason);
				log.info("Stop requested for pipeline run {} ({})", run.id(), reason);
			}
			return CancelResult.STOPPING;
		});
	}

	/** Returns whether a run can still progress. */
	boolean reconcile(PipelineId pipeline, RepositoryReference source) {
		var reconciliation = runs.locked(pipeline, source, run -> {
			var view = recordOutcome(run);
			if (view.status().isTerminal()) {
				return new Reconciliation(false, List.of());
			}
			var stop = run.stopReason();
			var now = clock.instant();
			if (stop == null && !runDeadline(run).isAfter(now)) {
				stop = StopReason.RUN_TIMEOUT;
				runs.requestStop(run.id(), stop);
				log.warn("Pipeline run {} reached its deadline", run.id());
			}
			var active = new ArrayList<ActiveJob>();
			for (var step : jobs.findPipelineStepStatuses(pipeline, source)) {
				if (step.status().isTerminal()) {
					continue;
				}
				var id = step.reference().jobId();
				if (stop != null || step.runnerAssigned()) {
					reconcileJob(run, id, stop, now).ifPresent(active::add);
				}
			}
			var current = recordOutcome(new Run(run.id(), run.pipeline(), run.source(), run.createdAt(),
					view.status(), stop, view.failureCode()));
			return new Reconciliation(stop == null && !current.status().isTerminal(), active);
		});
		if (reconciliation.isEmpty()) {
			return false;
		}

		var result = reconciliation.get();
		for (var job : result.active()) {
			signalCancellation(job);
		}
		if (!result.active().isEmpty()) {
			runs.locked(pipeline, source, this::recordOutcome);
		}
		return result.maySchedule();
	}

	private Optional<ActiveJob> reconcileJob(Run run, JobId id, StopReason stop, Instant now) {
		var dispatch = runs.dispatch(id);
		// Legacy assignments have no transmitted deadline. Use the run deadline
		// as their local reconciliation bound and signal the Runner if possible.
		var deadline = dispatch.deadline() == null ? runDeadline(run) : dispatch.deadline();
		var graceElapsed = !deadline.plus(CLEANUP_GRACE).isAfter(now);
		if (stop == null && !graceElapsed) {
			return Optional.empty();
		}
		return jobs.update(id, job -> {
			if (job.status().isTerminal()) {
				return Optional.<ActiveJob>empty();
			}
			var assignment = job.runnerAssignment();
			if (stop != null && assignment.isEmpty()) {
				job.cancel(completionTime(job, now));
			} else if (assignment.isPresent() && graceElapsed) {
				finishUnconfirmedJob(job, dispatch, stop, now);
			} else if (stop != null && assignment.isPresent()) {
				return Optional.of(new ActiveJob(id, assignment.get(), dispatch.confirmed()));
			}
			return Optional.<ActiveJob>empty();
		}).orElseThrow();
	}

	private void finishUnconfirmedJob(Job job, Dispatch dispatch, StopReason stop, Instant now) {
		var completed = completionTime(job, now);
		if (stop != null) {
			job.cancel(completed);
		} else if (job.status() == JobStatus.RUNNING) {
			job.fail(new JobFailure("JOB_TIMEOUT", "Job execution deadline and cleanup grace elapsed", null), completed);
		} else {
			job.cancel(completed);
			runs.recordDispatch(job.id(), new Dispatch(dispatch.attempts(), dispatch.deadline(), null, dispatch.confirmed() ? "JOB_TIMEOUT" : "EXECUTION_UNCONFIRMED", dispatch.confirmed()));
		}
		log.warn("Settled job {} after its execution deadline and cleanup grace elapsed", job.id().value());
	}

	private void signalCancellation(ActiveJob job) {
		if (runner.cancellationEnabled() && runs.claimCancellation(job.id(), clock.instant())) {
			cancellations.signal(job.id(), job.assignment(), job.confirmed());
		}
	}

	/** Claims a dispatch atomically with its deadline and attempt count. */
	<T> Optional<TimedClaim<T>> claim(PipelineId pipeline, RepositoryReference source, JobId id,
			Supplier<Optional<T>> assign) {
		return runs.locked(pipeline, source, run -> {
			var now = clock.instant();
			var runDeadline = runDeadline(run);
			if (run.status().isTerminal() || run.stopReason() != null || !runDeadline.isAfter(now)) {
				return Optional.<TimedClaim<T>>empty();
			}
			var dispatch = runs.dispatch(id);
			if (dispatch.retryAt() != null && dispatch.retryAt().isAfter(now)) {
				return Optional.<TimedClaim<T>>empty();
			}
			return assign.get().map(assignment -> {
				var jobDeadline = now.plus(policy.jobTimeout());
				var deadline = jobDeadline.isBefore(runDeadline) ? jobDeadline : runDeadline;
				var attempt = dispatch.attempts() + 1;
				runs.recordDispatch(id, new Dispatch(attempt, deadline, null, null, false));
				log.info("Claimed dispatch attempt {} for job {} in pipeline run {} (deadline {})",
						attempt, id.value(), run.id(), deadline);
				return new TimedClaim<>(assignment, deadline, deadline.equals(runDeadline));
			});
		}).orElse(Optional.empty());
	}

	void confirm(JobId id) {
		runs.confirm(id);
	}

	/** A definite refusal proves the command was never admitted. Only that result can be retried. */
	boolean refuse(PipelineId pipeline, RepositoryReference source, JobId id, RunnerAssignment assignment,
			boolean retryable, String reason) {
		return runs.locked(pipeline, source, run -> jobs.update(id, job -> {
			if (job.status() != JobStatus.QUEUED || job.runnerAssignment().filter(assignment::equals).isEmpty()) {
				return false;
			}
			var dispatch = runs.dispatch(id);
			var now = clock.instant();
			var deadline = runDeadline(run);
			var stop = run.stopReason();
			if (stop == null && !deadline.isAfter(now)) {
				stop = StopReason.RUN_TIMEOUT;
				runs.requestStop(run.id(), stop);
			}
			var capacity = "DISPATCH_AT_CAPACITY".equals(reason) || "DISPATCH_QUARANTINED".equals(reason);
			var chargedAttempts = capacity ? Math.max(0, dispatch.attempts() - 1) : dispatch.attempts();
			var delay = Duration.ofSeconds(5L << Math.min(4, Math.max(0, dispatch.attempts() - 1)));
			var retryAt = now.plus(delay);
			if (capacity && retryAt.isAfter(deadline)) {
				retryAt = deadline;
			}
			if (retryable && (capacity || dispatch.attempts() < policy.maxDispatchAttempts()) && (capacity || retryAt.isBefore(deadline))
					&& stop == null) {
				job.clearRejectedAssignment(assignment);
				runs.recordDispatch(id, new Dispatch(chargedAttempts, null, retryAt, null, false));
				log.info("Job {} refused on dispatch attempt {}; next eligible at {}", id.value(), dispatch.attempts(), retryAt);
				return false;
			}
			String failureCode = null;
			if (stop == null) {
				failureCode = retryable ? "DISPATCH_RETRIES_EXHAUSTED" : reason;
			}
			job.cancel(completionTime(job, now));
			runs.recordDispatch(id, new Dispatch(dispatch.attempts(), null, null, failureCode, false));
			log.warn("Job {} ended after {} dispatch attempts ({})", id.value(), dispatch.attempts(), failureCode);
			return true;
		}).orElse(false)).orElse(false);
	}

	/** Reconciles one page per tick, including runs with only assigned or running work. */
	void scan(BiConsumer<PipelineId, RepositoryReference> advance) {
		var page = runs.openAfter(cursor);
		if (page.isEmpty() && cursor != 0) {
			page = runs.openAfter(0);
		}
		cursor = page.isEmpty() ? 0 : page.getLast().id();
		for (var run : page) {
			try {
				advance.accept(run.pipeline(), run.source());
			} catch (RuntimeException exception) {
				log.error("Could not reconcile pipeline run {}", run.id(), exception);
			}
		}
	}

	private Run recordOutcome(Run run) {
		if (run.status().isTerminal()) {
			return run;
		}
		var steps = jobs.findPipelineStepStatuses(run.pipeline(), run.source());
		if (steps.isEmpty()) {
			return run;
		}

		var status = run.status();
		String failure = null;
		Instant completed = null;
		if (steps.stream().allMatch(step -> step.status().isTerminal())) {
			var stopped = run.stopReason();
			if (stopped == StopReason.USER_CANCELLED) {
				status = PipelineStatus.CANCELLED;
				failure = stopped.name();
			} else if (stopped == StopReason.RUN_TIMEOUT) {
				status = PipelineStatus.FAILED;
				failure = stopped.name();
			} else {
				String dispatchFailure = null;
				for (var step : steps) {
					var id = step.reference().jobId();
					if (step.status() == JobStatus.FAILED) {
						var code = jobs.find(id).orElseThrow().failure().orElseThrow().code();

						if (failure == null) {
							failure = code;
						}
					}
					if (step.status() == JobStatus.CANCELLED && dispatchFailure == null) {
						dispatchFailure = runs.dispatch(id).failureCode();
					}
				}
				if (failure == null) {
					failure = dispatchFailure;
				}
				if (failure != null) {
					status = PipelineStatus.FAILED;
				} else if (steps.stream().allMatch(step -> step.status() == JobStatus.SUCCEEDED)) {
					status = PipelineStatus.SUCCEEDED;
				} else {
					status = PipelineStatus.CANCELLED;
					failure = "STEP_CANCELLED";
				}
			}
			completed = clock.instant();
		} else if (status == PipelineStatus.PENDING && steps.stream().anyMatch(
				step -> step.status() == JobStatus.RUNNING || step.status() == JobStatus.SUCCEEDED || step.status() == JobStatus.FAILED)) {
			status = PipelineStatus.RUNNING;
		}
		if (status == run.status()) {
			return run;
		}
		if (run.status() == PipelineStatus.PENDING && status == PipelineStatus.SUCCEEDED) {
			// A terminal report can supply the start time in the same transaction.
			runs.recordStatus(run.id(), PipelineStatus.RUNNING, null, null);
		}
		runs.recordStatus(run.id(), status, failure, completed);
		if (status.isTerminal()) {
			log.info("Pipeline run {} finished with {} ({})", run.id(), status, failure);
		}
		return new Run(run.id(), run.pipeline(), run.source(), run.createdAt(), status, run.stopReason(), failure);
	}

	private Instant runDeadline(Run run) {
		return run.createdAt().plus(policy.runTimeout());
	}

	private static Instant completionTime(Job job, Instant now) {
		return job.startedAt().filter(start -> start.isAfter(now)).orElse(now);
	}

	enum CancelResult { STOPPING, FINISHED }

	record TimedClaim<T>(T assignment, Instant deadline, boolean runDeadline) {
		TimedClaim(T assignment, Instant deadline) {
			this(assignment, deadline, false);
		}
	}

	private record ActiveJob(JobId id, RunnerAssignment assignment, boolean confirmed) { }

	private record Reconciliation(boolean maySchedule, List<ActiveJob> active) { }
}
