package io.zeroyaml.controlplane.domain.pipeline;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import io.zeroyaml.controlplane.domain.job.JobId;
import io.zeroyaml.controlplane.domain.job.JobStatus;

/**
 * Dependency-aware scheduling decision for the recorded steps of one pipeline
 * run.
 *
 * <p>The schedule is a pure function of the recorded step states: it performs
 * no I/O, keeps no memory of earlier decisions, and returns the same decisions
 * for the same input, so the application layer can compute it again after every
 * change, including after a restart. One decision is returned for each step, in
 * the order the steps were supplied.</p>
 *
 * <h2>Rules</h2>
 *
 * <p>A step is <em>waiting</em> while its Job is created, or queued without a
 * Runner assignment: nothing has been sent to a Runner yet, so its dependencies
 * still decide whether it may start. Recorded dependencies never change, but a
 * Job queued before migration V4 received its dependencies from the V4 backfill,
 * which can name Jobs that had not succeeded when it was queued. A queued Job is
 * therefore checked again until it is assigned.</p>
 *
 * <ul>
 *   <li>A waiting step is {@link StepDecision.Ready} only when every Job it
 *       depends on has succeeded. A step without dependencies is ready at once,
 *       so independent steps are ready together.</li>
 *   <li>A waiting step can never run when at least one of its dependencies ended
 *       without success: it failed, was cancelled, was skipped, or can itself
 *       never run by this schedule. This is therefore transitive. A dependency
 *       that names no recorded Job of the run can never succeed and is treated
 *       the same way. Such a created step is {@link StepDecision.Skip}; such a
 *       queued step is {@link StepDecision.Withdraw}, because only a Job that
 *       was never queued can be recorded as skipped.</li>
 *   <li>Any other waiting step is {@link StepDecision.Blocked} and names the
 *       dependencies it still waits for.</li>
 *   <li>A queued step with a Runner assignment may already have been sent to
 *       that Runner, so its dependencies are no longer consulted and it is
 *       {@link StepDecision.Dispatched} until the Runner reports it; a running
 *       step is {@link StepDecision.Running}; a terminal step is
 *       {@link StepDecision.Settled}.</li>
 * </ul>
 *
 * <p>A dependency names one Job: the Job that the plan recording the dependency
 * created for the step it depends on. A Job of an earlier or later plan for the
 * same step name never satisfies or blocks it, so plans recorded for the same
 * run cannot make their Jobs wait for each other.</p>
 *
 * <p>Failure of one step never affects a step that does not depend on it,
 * directly or transitively; independent steps keep running.</p>
 */
public final class PipelineSchedule {

	private final List<StepDecision> decisions;

	private PipelineSchedule(List<StepDecision> decisions) {
		this.decisions = List.copyOf(decisions);
	}

	/**
	 * Decides what each recorded step of a run needs next.
	 *
	 * @param steps recorded steps of one run, in step order
	 * @return the schedule, with one decision per supplied step
	 * @throws IllegalArgumentException when two steps name the same Job
	 */
	public static PipelineSchedule of(List<StepState> steps) {
		Objects.requireNonNull(steps, "steps must not be null");
		var states = List.copyOf(steps);
		var indexesByJob = new HashMap<JobId, Integer>();
		for (var index = 0; index < states.size(); index++) {
			if (indexesByJob.putIfAbsent(states.get(index).jobId(), index) != null) {
				throw new IllegalArgumentException("Job " + states.get(index).jobId().value() + " is supplied twice");
			}
		}

		var doomed = decideDoomed(states, indexesByJob);
		var decisions = new ArrayList<StepDecision>(states.size());
		for (var index = 0; index < states.size(); index++) {
			decisions.add(decide(states, indexesByJob, doomed, index));
		}
		return new PipelineSchedule(decisions);
	}

	/**
	 * Returns one decision per step, in the order the steps were supplied.
	 *
	 * @return the decisions; unmodifiable
	 */
	public List<StepDecision> decisions() {
		return decisions;
	}

	/**
	 * Indicates whether no step can run any more once the {@link StepDecision.Skip}
	 * and {@link StepDecision.Withdraw} decisions are recorded: every step is
	 * settled, is to be skipped, or is to be withdrawn.
	 *
	 * @return {@code true} when the run has nothing left to execute
	 */
	public boolean isComplete() {
		return decisions.stream().allMatch(decision -> decision instanceof StepDecision.Settled
				|| decision instanceof StepDecision.Skip || decision instanceof StepDecision.Withdraw);
	}

	/**
	 * Marks every waiting step that can never run. The loop repeats until nothing
	 * changes, so this propagates whatever order the steps are supplied in. Each
	 * pass marks at least one more step or ends, which bounds it by the number of
	 * steps.
	 */
	private static boolean[] decideDoomed(List<StepState> states, Map<JobId, Integer> indexesByJob) {
		var doomed = new boolean[states.size()];
		var changed = true;
		while (changed) {
			changed = false;
			for (var index = 0; index < states.size(); index++) {
				var state = states.get(index);
				if (!state.isWaiting() || doomed[index]) {
					continue;
				}
				for (var dependency : state.dependsOn()) {
					if (outcomeOf(dependency, states, indexesByJob, doomed) == DependencyOutcome.UNSUCCESSFUL) {
						doomed[index] = true;
						changed = true;
						break;
					}
				}
			}
		}
		return doomed;
	}

	private static StepDecision decide(List<StepState> states, Map<JobId, Integer> indexesByJob,
			boolean[] doomed, int index) {
		var state = states.get(index);
		if (!state.isWaiting()) {
			return switch (state.status()) {
				case QUEUED -> new StepDecision.Dispatched();
				case RUNNING -> new StepDecision.Running();
				case SUCCEEDED, FAILED, CANCELLED, SKIPPED -> new StepDecision.Settled(state.status());
				case CREATED -> throw new IllegalStateException("a created step is always waiting");
			};
		}
		var unsuccessful = new ArrayList<JobId>();
		var pending = new ArrayList<JobId>();
		for (var dependency : state.dependsOn()) {
			switch (outcomeOf(dependency, states, indexesByJob, doomed)) {
				case UNSUCCESSFUL -> unsuccessful.add(dependency);
				case PENDING -> pending.add(dependency);
				case SUCCEEDED -> {
					// Satisfied; nothing to wait for.
				}
			}
		}
		if (doomed[index]) {
			return state.status() == JobStatus.CREATED
					? new StepDecision.Skip(unsuccessful)
					: new StepDecision.Withdraw(unsuccessful);
		}
		return pending.isEmpty() ? new StepDecision.Ready() : new StepDecision.Blocked(pending);
	}

	private static DependencyOutcome outcomeOf(JobId dependency, List<StepState> states,
			Map<JobId, Integer> indexesByJob, boolean[] doomed) {
		var index = indexesByJob.get(dependency);
		if (index == null || doomed[index]) {
			return DependencyOutcome.UNSUCCESSFUL;
		}
		var status = states.get(index).status();
		if (status == JobStatus.SUCCEEDED) {
			return DependencyOutcome.SUCCEEDED;
		}
		return status.isTerminal() ? DependencyOutcome.UNSUCCESSFUL : DependencyOutcome.PENDING;
	}

	private enum DependencyOutcome {
		SUCCEEDED,
		PENDING,
		UNSUCCESSFUL
	}

	/**
	 * Recorded state of one step of a run: the Job that executes it, the Jobs it
	 * depends on, the Job's status, and whether the Job is assigned to a Runner.
	 *
	 * @param jobId Job executing the step; unique within one schedule
	 * @param dependsOn Jobs that must succeed first; copied defensively
	 * @param status current status of the step's Job
	 * @param runnerAssigned whether the step's Job records a Runner assignment
	 */
	public record StepState(JobId jobId, List<JobId> dependsOn, JobStatus status, boolean runnerAssigned) {

		public StepState {
			Objects.requireNonNull(jobId, "jobId must not be null");
			Objects.requireNonNull(dependsOn, "dependsOn must not be null");
			dependsOn = List.copyOf(dependsOn);
			Objects.requireNonNull(status, "status must not be null");
		}

		/** Nothing was sent to a Runner yet, so the dependencies still decide whether the step may start. */
		private boolean isWaiting() {
			return status == JobStatus.CREATED || status == JobStatus.QUEUED && !runnerAssigned;
		}
	}

	/** What one step needs next. */
	public sealed interface StepDecision {

		/** The step's Job may be dispatched now: every dependency succeeded. */
		record Ready() implements StepDecision { }

		/** The step's Job is assigned to a Runner and its dispatch is still open. */
		record Dispatched() implements StepDecision { }

		/**
		 * The step waits for dependencies that have not ended yet.
		 *
		 * @param waitingOn the dependencies still pending, in the step's dependency order
		 */
		record Blocked(List<JobId> waitingOn) implements StepDecision {

			public Blocked {
				waitingOn = List.copyOf(waitingOn);
			}
		}

		/**
		 * The created step can never run and its Job is to be recorded as
		 * {@link JobStatus#SKIPPED}.
		 *
		 * @param unsuccessfulDependencies the dependencies that ended without success or name no
		 *        recorded Job, in the step's dependency order
		 */
		record Skip(List<JobId> unsuccessfulDependencies) implements StepDecision {

			public Skip {
				unsuccessfulDependencies = List.copyOf(unsuccessfulDependencies);
			}
		}

		/**
		 * The step was queued without a Runner, and one of its recorded dependencies,
		 * for example one set by the V4 backfill, ended without success, so it can
		 * never run. Its Job is to be
		 * recorded as {@link JobStatus#CANCELLED}: it was queued, so it cannot be
		 * skipped.
		 *
		 * @param unsuccessfulDependencies the dependencies that ended without success or name no
		 *        recorded Job, in the step's dependency order
		 */
		record Withdraw(List<JobId> unsuccessfulDependencies) implements StepDecision {

			public Withdraw {
				unsuccessfulDependencies = List.copyOf(unsuccessfulDependencies);
			}
		}

		/** The step's Job is executing. */
		record Running() implements StepDecision { }

		/**
		 * The step's Job reached a terminal state.
		 *
		 * @param status the terminal state
		 */
		record Settled(JobStatus status) implements StepDecision { }
	}
}
