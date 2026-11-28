package io.zeroyaml.controlplane.orchestration;

import java.time.Clock;
import java.util.EnumMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

import io.grpc.Status;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import io.zeroyaml.controlplane.domain.job.Job;
import io.zeroyaml.controlplane.domain.job.JobId;
import io.zeroyaml.controlplane.domain.job.JobStatus;
import io.zeroyaml.controlplane.domain.job.RepositoryReference;
import io.zeroyaml.controlplane.domain.job.RunnerAssignment;
import io.zeroyaml.controlplane.domain.pipeline.PipelineId;
import io.zeroyaml.controlplane.domain.pipeline.PipelineSchedule;
import io.zeroyaml.controlplane.domain.pipeline.PipelineSchedule.StepDecision;
import io.zeroyaml.controlplane.execution.JobStore;
import io.zeroyaml.controlplane.execution.PipelineJobReference;
import io.zeroyaml.controlplane.runner.JobDispatchResult;
import io.zeroyaml.controlplane.runner.RunnerClient;
import io.zeroyaml.controlplane.runner.RunnerClientException;
import io.zeroyaml.controlplane.runner.JobRejectionReason;
import io.zeroyaml.controlplane.scheduling.RunnerSelectionOutcome;
import io.zeroyaml.controlplane.scheduling.RunnerSelector;

/**
 * Moves a pipeline forward in dependency order: a step is dispatched only after
 * every step it depends on succeeded, and a step whose dependency ended without
 * success is recorded as {@link JobStatus#SKIPPED}.
 *
 * <p>Every call reads the recorded state and dependencies of all steps and acts
 * on the {@link PipelineSchedule} computed from them, so calling it again for
 * the same pipeline, for example after a redelivered push or a restart, never
 * dispatches a step twice. Callers serialize calls, including retry scans.</p>
 *
 * <h2>Scheduling</h2>
 *
 * <p>Within one call, every step that is ready is dispatched, in step order, so
 * independent steps start together and the order of dispatch is the same every
 * time. Skips are recorded first, in step order. A step that waits for a
 * dependency is left untouched; the completion of that dependency calls this
 * class again. A failed, cancelled, or skipped step affects only the steps that
 * depend on it, directly or transitively; independent steps keep running. An
 * failure to record one step's skip, withdrawal, or dispatch is logged and does
 * not stop the other steps.</p>
 *
 * <p>A queued Job without a Runner assignment is checked against its recorded
 * dependencies again before every dispatch, because a revised plan can add a
 * dependency while it waits for a Runner. It waits again when that dependency is
 * pending, and it is cancelled, together with the skips of its dependents, when
 * the dependency ended without success.</p>
 *
 * <h2>Dispatch</h2>
 *
 * <p>A step is queued, a Runner is selected, and the Job is assigned to that
 * Runner in one {@link JobStore#update}, before {@code RunJob} is sent. The
 * Runner may report the start of execution before its acknowledgment arrives,
 * and the recorded assignment is what makes that report, and the Job's log
 * writes, attributable. The outcome of the dispatch is then handled as:</p>
 *
 * <ul>
 *   <li>accepted by the assigned Runner process: nothing more; status reports
 *       drive the Job from here;</li>
 *   <li>rejected as unavailable: clear the assignment so a later call can retry,
 *       and send nothing more;</li>
 *   <li>accepted by another process, otherwise rejected, or refused with
 *       {@code INVALID_ARGUMENT} or {@code FAILED_PRECONDITION}: the Job is
 *       cancelled with the reason logged, and the steps that depend on it are
 *       skipped;</li>
 *   <li>any other failure, including a malformed answer: whether the Runner
 *       started the Job is unknown, so it stays queued and assigned, and nothing
 *       more is sent. If the Runner did start it, its reports are still
 *       accepted.</li>
 * </ul>
 *
 * <p>All dispatches go to one Runner endpoint, so once it is unavailable or its
 * answer is unknown, the remaining ready steps of the call are only queued
 * without an assignment, where the retry scan finds them. One retry scan counts
 * as one call, whatever number of pipeline runs it advances.</p>
 *
 * <p>When no Runner is eligible, the Job stays queued without an assignment.
 * The next call for the pipeline selects again. One call attempts each Job at
 * most once, and a retry scan advances each pipeline run at most once, however
 * many of its Jobs are queued, so a Runner that keeps rejecting dispatches costs
 * one attempt per scan.</p>
 */
@Component
class PipelineProgression {

	private static final Logger log = LoggerFactory.getLogger(PipelineProgression.class);

	private final JobStore jobs;
	private final RunnerSelector selector;
	private final RunnerClient runner;
	private final Clock clock;
	private JobId retryCursor;

	PipelineProgression(JobStore jobs, RunnerSelector selector, RunnerClient runner, Clock clock) {
		this.jobs = Objects.requireNonNull(jobs, "jobs must not be null");
		this.selector = Objects.requireNonNull(selector, "selector must not be null");
		this.runner = Objects.requireNonNull(runner, "runner must not be null");
		this.clock = Objects.requireNonNull(clock, "clock must not be null");
	}

	/**
	 * Reconciles a bounded page of queued Jobs, including after a process restart.
	 *
	 * <p>Advancing a run already dispatches every ready step of it, so the page is
	 * reduced to its distinct runs first and each run is advanced once. A Job left
	 * queued by that attempt is retried by the next scan, not again in this one.</p>
	 */
	void retryQueued() {
		var pending = jobs.findQueuedUnassignedAfter(retryCursor);
		if (pending.isEmpty() && retryCursor != null) {
			// The previous page was the last one; start over now instead of losing a scan.
			pending = jobs.findQueuedUnassignedAfter(null);
		}
		if (pending.isEmpty()) {
			retryCursor = null;
			return;
		}
		var runs = new LinkedHashSet<PipelineRun>();
		for (var id : pending) {
			try {
				runOf(id).ifPresent(runs::add);
			} catch (RuntimeException ex) {
				log.error("Could not retry queued job {}", id.value(), ex);
			}
		}
		var call = new AdvanceCall();
		for (var run : runs) {
			try {
				advance(run.pipelineId(), run.source(), call);
			} catch (RuntimeException ex) {
				log.error("Could not retry queued jobs of pipeline {} at {}", run.pipelineId().value(),
						run.source().revision(), ex);
			}
		}
		retryCursor = pending.getLast();
	}

	/** Advances the pipeline that the completed Job belongs to, if it belongs to one. */
	void advanceAfter(JobId completedJob) {
		Objects.requireNonNull(completedJob, "completedJob must not be null");
		runOf(completedJob).ifPresent(run -> advance(run.pipelineId(), run.source()));
	}

	private Optional<PipelineRun> runOf(JobId jobId) {
		return jobs.find(jobId).flatMap(job -> jobs.findPipelineJob(jobId)
				.map(reference -> new PipelineRun(reference.pipelineId(), job.repository())));
	}

	/**
	 * Records the skips and dispatches the ready steps of one pipeline run.
	 *
	 * <p>An abandoned dispatch cancels its Job, which can make further steps
	 * skippable, so the schedule is computed again until a pass abandons nothing.
	 * An abandoned Job is cancelled, or has already left the queue through a
	 * concurrent status report; either way it is never dispatched again, which
	 * bounds the passes by the number of steps. A Job attempted in an earlier pass
	 * is not attempted again: one that stayed queued waits for the next call.
	 * Withdrawals are recorded together with the skips, so the same pass already
	 * accounts for them.</p>
	 */
	void advance(PipelineId pipelineId, RepositoryReference source) {
		Objects.requireNonNull(pipelineId, "pipelineId must not be null");
		Objects.requireNonNull(source, "source must not be null");

		advance(pipelineId, source, new AdvanceCall());
	}

	private void advance(PipelineId pipelineId, RepositoryReference source, AdvanceCall call) {
		var abandoned = true;
		while (abandoned) {
			abandoned = advanceOnce(pipelineId, source, call);
		}
	}

	/** Returns true when a dispatch was abandoned, so the schedule must be computed again. */
	private boolean advanceOnce(PipelineId pipelineId, RepositoryReference source, AdvanceCall call) {
		var steps = jobs.findPipelineStepStatuses(pipelineId, source);
		if (steps.isEmpty()) {
			return false;
		}
		var schedule = PipelineSchedule.of(steps.stream()
				.map(step -> new PipelineSchedule.StepState(step.reference().jobId(), step.dependsOn(), step.status(),
						step.runnerAssigned()))
				.toList());
		var decisions = schedule.decisions();
		var stepsByJob = steps.stream().map(JobStore.PipelineStepStatus::reference)
				.collect(Collectors.toMap(PipelineJobReference::jobId, Function.identity()));

		for (var index = 0; index < steps.size(); index++) {
			var step = steps.get(index).reference();
			try {
				switch (decisions.get(index)) {
					case StepDecision.Skip skip -> skip(step, describe(skip.unsuccessfulDependencies(), stepsByJob));
					case StepDecision.Withdraw withdraw ->
							withdraw(step, describe(withdraw.unsuccessfulDependencies(), stepsByJob));
					default -> {
						// Handled below, after every skip and withdrawal is attempted.
					}
				}
			}
			catch (RuntimeException ex) {
				log.error("Could not skip or withdraw job {} (pipeline {} step {} '{}')", step.jobId().value(),
						step.pipelineId().value(), step.position(), step.stepName(), ex);
			}
		}
		var abandoned = false;
		for (var index = 0; index < steps.size(); index++) {
			var step = steps.get(index).reference();
			switch (decisions.get(index)) {
				case StepDecision.Ready ready -> {
					if (call.attempted.add(step.jobId())) {
						abandoned |= dispatchOrHold(steps.get(index), call);
					}
				}
				case StepDecision.Dispatched dispatched -> {
					// Its Runner's reports drive it from here.
				}
				case StepDecision.Blocked blocked -> log.debug(
						"Job {} (pipeline {} step {} '{}') waits for {}", step.jobId().value(),
						step.pipelineId().value(), step.position(), step.stepName(),
						describe(blocked.waitingOn(), stepsByJob));
				case StepDecision.Skip skip -> {
					// Recorded above, before any dispatch.
				}
				case StepDecision.Withdraw withdraw -> {
					// Recorded above, before any dispatch.
				}
				case StepDecision.Running running -> {
					// Its completion calls this class again.
				}
				case StepDecision.Settled settled -> {
					// Nothing left to do for this step.
				}
			}
		}
		if (!abandoned && schedule.isComplete()) {
			logFinished(pipelineId, source);
		}
		return abandoned;
	}

	/**
	 * Dispatches one ready step, or only queues it once the call holds dispatches. A
	 * Job store failure is contained here so that it never keeps independent ready
	 * steps from starting.
	 *
	 * @return true when the step was abandoned, so the schedule must be computed again
	 */
	private boolean dispatchOrHold(JobStore.PipelineStepStatus status, AdvanceCall call) {
		var step = status.reference();
		try {
			if (call.dispatchesHeld) {
				if (status.status() == JobStatus.CREATED) {
					hold(step);
				}
				return false;
			}
			var outcome = dispatch(step);
			call.dispatchesHeld = outcome == DispatchOutcome.HOLD_REMAINING;
			return outcome == DispatchOutcome.ABANDONED;
		}
		catch (RuntimeException ex) {
			log.error("Could not dispatch job {} (pipeline {} step {} '{}')", step.jobId().value(),
					step.pipelineId().value(), step.position(), step.stepName(), ex);
			return false;
		}
	}

	/** Queues a ready step without a Runner, which is the state the retry scan looks for. */
	private void hold(PipelineJobReference step) {
		jobs.update(step.jobId(), job -> {
			if (job.status() == JobStatus.CREATED) {
				job.queue(clock.instant());
			}
			return job.status();
		});
	}

	private DispatchOutcome dispatch(PipelineJobReference step) {
		var claim = jobs.update(step.jobId(), job -> claim(job, step)).orElseThrow();
		if (!(claim instanceof Claim.Assigned assigned)) {
			return DispatchOutcome.HANDLED;
		}

		var job = assigned.job();
		JobDispatchResult result;
		try {
			result = runner.dispatchJob(job);
		}
		catch (RunnerClientException ex) {
			if (ex.getStatusCode() == Status.Code.INVALID_ARGUMENT || ex.getStatusCode() == Status.Code.FAILED_PRECONDITION) {
				return abandon(step, "runner refused the job with " + ex.getStatusCode()
						+ "; dispatching it again to this runner cannot succeed");
			}
			log.warn("Dispatch of job {} (pipeline {} step {}) to runner {} ended with {}; it stays queued and "
							+ "assigned, because the runner may have started it",
					job.id().value(), step.pipelineId().value(), step.position(), assigned.runner().runnerId(),
					ex.getStatusCode());
			return DispatchOutcome.HOLD_REMAINING;
		}
		catch (RuntimeException ex) {
			log.error("Dispatch of job {} (pipeline {} step {}) to runner {} failed unexpectedly; it stays queued and "
							+ "assigned, because the runner may have started it",
					job.id().value(), step.pipelineId().value(), step.position(), assigned.runner().runnerId(), ex);
			return DispatchOutcome.HOLD_REMAINING;
		}

		if (!result.isAccepted()) {
			if (result.rejection().orElseThrow() == JobRejectionReason.RUNNER_UNAVAILABLE) {
				jobs.update(step.jobId(), current -> {
					if (current.status() == JobStatus.QUEUED
							&& current.runnerAssignment().filter(assigned.runner()::equals).isPresent()) {
						current.clearRejectedAssignment(assigned.runner());
					}
					return current.status();
				});
				log.info("Job {} (pipeline {} step {} '{}') stays queued: runner {} is unavailable ({})",
						job.id().value(), step.pipelineId().value(), step.position(), step.stepName(),
						assigned.runner().runnerId(), result.message());
				return DispatchOutcome.HOLD_REMAINING;
			}
			return abandon(step, "runner rejected the dispatch: " + result.rejection().orElseThrow() + " (" + result.message() + ")");
		}
		if (!result.runnerAssignment().orElseThrow().equals(assigned.runner())) {
			// Only one Runner endpoint is configured. A different process answering
			// means the selected Runner is not the one behind it, and that process's
			// reports would be refused, so the Job cannot finish.
			var answered = result.runnerAssignment().orElseThrow();
			return abandon(step, "runner " + answered.runnerId() + " instance " + answered.instanceId()
					+ " accepted the job, but it was assigned to runner " + assigned.runner().runnerId()
					+ " instance " + assigned.runner().instanceId()
					+ "; the configured zeroyaml.runner endpoint must reach the registered runner");
		}
		log.info("Dispatched job {} (pipeline {} step {} '{}') to runner {} instance {}",
				job.id().value(), step.pipelineId().value(), step.position(), step.stepName(),
				assigned.runner().runnerId(), assigned.runner().instanceId());
		return DispatchOutcome.HANDLED;
	}

	private Claim claim(Job job, PipelineJobReference step) {
		if (job.status() == JobStatus.CREATED) {
			job.queue(clock.instant());
		}
		if (job.status() != JobStatus.QUEUED || job.runnerAssignment().isPresent()) {
			return new Claim.NotAssigned();
		}
		return switch (selector.select(job)) {
			case RunnerSelectionOutcome.Selected selected -> {
				job.assign(selected.dispatch().runner());
				yield new Claim.Assigned(job, selected.dispatch().runner());
			}
			case RunnerSelectionOutcome.NoAvailableRunner blocked -> {
				log.warn("Job {} (pipeline {} step {}) stays queued: {}",
						job.id().value(), step.pipelineId().value(), step.position(), blocked.message());
				yield new Claim.NotAssigned();
			}
		};
	}

	private DispatchOutcome abandon(PipelineJobReference step, String reason) {
		log.warn("Job {} (pipeline {} step {} '{}') is cancelled: {}",
				step.jobId().value(), step.pipelineId().value(), step.position(), step.stepName(), reason);
		jobs.update(step.jobId(), job -> {
			if (job.status() == JobStatus.QUEUED) {
				job.cancel(clock.instant());
			}
			return job.status();
		});
		return DispatchOutcome.ABANDONED;
	}

	/**
	 * Cancels a queued Job whose revised dependencies can no longer succeed. It is
	 * cancelled only while still queued without a Runner: an assignment recorded
	 * meanwhile means it may have been sent, and its Runner's reports decide it.
	 */
	private void withdraw(PipelineJobReference step, List<String> unsuccessfulDependencies) {
		var withdrawn = jobs.update(step.jobId(), job -> {
			if (job.status() != JobStatus.QUEUED || job.runnerAssignment().isPresent()) {
				return false;
			}
			job.cancel(clock.instant());
			return true;
		}).orElse(false);
		if (withdrawn) {
			log.info("Job {} (pipeline {} step {} '{}') is cancelled before dispatch because its dependencies {} "
							+ "did not succeed", step.jobId().value(), step.pipelineId().value(), step.position(),
					step.stepName(), unsuccessfulDependencies);
		}
	}

	private void skip(PipelineJobReference step, List<String> unsuccessfulDependencies) {
		var skipped = jobs.update(step.jobId(), job -> {
			if (job.status() != JobStatus.CREATED) {
				return false;
			}
			job.skip(clock.instant());
			return true;
		}).orElse(false);
		if (skipped) {
			log.info("Job {} (pipeline {} step {} '{}') is skipped because its dependencies {} did not succeed",
					step.jobId().value(), step.pipelineId().value(), step.position(), step.stepName(),
					unsuccessfulDependencies);
		}
	}

	/** Names dependencies for logs by step name and Job identity; one run can hold several Jobs per step name. */
	private static List<String> describe(List<JobId> dependencies, Map<JobId, PipelineJobReference> steps) {
		return dependencies.stream().map(dependency -> {
			var step = steps.get(dependency);
			return step == null
					? "unrecorded job " + dependency.value()
					: "'" + step.stepName() + "' (job " + dependency.value() + ")";
		}).toList();
	}

	/**
	 * Logs the recorded outcome of a run that has nothing left to execute. The
	 * statuses are read again instead of derived from the decisions, because a skip
	 * or withdrawal is not recorded when its Job changed concurrently.
	 */
	private void logFinished(PipelineId pipelineId, RepositoryReference source) {
		var statuses = jobs.findPipelineStepStatuses(pipelineId, source).stream()
				.map(JobStore.PipelineStepStatus::status).toList();
		if (!statuses.stream().allMatch(JobStatus::isTerminal)) {
			// A Job changed concurrently and is still open; its completion calls this class again.
			return;
		}
		var counts = new EnumMap<JobStatus, Integer>(JobStatus.class);
		statuses.forEach(status -> counts.merge(status, 1, Integer::sum));
		log.info("Pipeline {} finished: {} steps, {} succeeded, {} failed, {} cancelled, {} skipped",
				pipelineId.value(), statuses.size(), counts.getOrDefault(JobStatus.SUCCEEDED, 0),
				counts.getOrDefault(JobStatus.FAILED, 0), counts.getOrDefault(JobStatus.CANCELLED, 0),
				counts.getOrDefault(JobStatus.SKIPPED, 0));
	}

	private record PipelineRun(PipelineId pipelineId, RepositoryReference source) { }

	/** State of one {@link #advance} call or one retry scan, kept across its passes and runs. */
	private static final class AdvanceCall {

		private final Set<JobId> attempted = new HashSet<>();
		private boolean dispatchesHeld;
	}

	private enum DispatchOutcome {
		/** Accepted, left queued because no Runner was selected, or no longer dispatchable. */
		HANDLED,
		/** Cancelled, so the steps that depend on it cannot run either. */
		ABANDONED,
		/** The Runner is unavailable, or its answer is unknown, so nothing more is sent to it. */
		HOLD_REMAINING
	}

	private sealed interface Claim {

		record Assigned(Job job, RunnerAssignment runner) implements Claim { }

		record NotAssigned() implements Claim { }
	}
}
