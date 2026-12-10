package io.zeroyaml.controlplane.orchestration;

import java.util.ArrayList;
import java.util.List;
import java.time.Clock;
import java.time.Instant;
import java.util.LinkedHashSet;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Supplier;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import io.zeroyaml.controlplane.domain.job.Job;
import io.zeroyaml.controlplane.domain.job.JobId;
import io.zeroyaml.controlplane.domain.job.JobStatus;
import io.zeroyaml.controlplane.domain.job.RepositoryReference;
import io.zeroyaml.controlplane.domain.pipeline.PipelineId;
import io.zeroyaml.controlplane.execution.JobStore;
import io.zeroyaml.controlplane.orchestration.PipelineRunLifecycle.TimedClaim;
import io.zeroyaml.controlplane.domain.job.RunnerAssignment;
import io.zeroyaml.controlplane.runner.JobDispatchResult;
import io.zeroyaml.controlplane.runner.RunnerClient;
import io.zeroyaml.controlplane.runner.RunnerInfo;
import io.zeroyaml.controlplane.runner.RunnerPingResult;
import io.zeroyaml.controlplane.scheduling.JobDispatchContext;
import io.zeroyaml.controlplane.scheduling.RunnerSelectionOutcome;
import io.zeroyaml.controlplane.scheduling.RunnerSelector;

/** Test doubles for the edges of pipeline orchestration. */
final class OrchestrationTestDoubles {

	static final RunnerAssignment RUNNER = new RunnerAssignment("runner-1", "instance-1");

	private OrchestrationTestDoubles() {
	}

	/** Isolates dependency scheduling tests from persistence and timing policy. */
	static PipelineProgression progression(JobStore jobs, RunnerSelector selector, RunnerClient runner, Clock clock) {
		var lifecycle = mock(PipelineRunLifecycle.class);
		when(lifecycle.reconcile(any(), any())).thenReturn(true);
		doAnswer(call -> {
			Supplier<Optional<Object>> assign = call.getArgument(3);
			return assign.get().map(assignment -> new TimedClaim<>(assignment, clock.instant().plusSeconds(60)));
		}).when(lifecycle).claim(any(), any(), any(), any());
		doAnswer(call -> jobs.update(call.<JobId>getArgument(2), job -> {
			if (job.status() != JobStatus.QUEUED) {
				return false;
			}
			if (call.<Boolean>getArgument(4)) {
				job.clearRejectedAssignment(call.getArgument(3));
				return false;
			}
			job.cancel(clock.instant());
			return true;
		}).orElse(false)).when(lifecycle).refuse(any(), any(), any(), any(), anyBoolean(), any());

		var cursor = new AtomicReference<JobId>();
		doAnswer(call -> {
			BiConsumer<PipelineId, RepositoryReference> advance = call.getArgument(0);
			var page = jobs.findQueuedUnassignedAfter(cursor.get());
			if (page.isEmpty() && cursor.get() != null) {
				page = jobs.findQueuedUnassignedAfter(null);
			}
			cursor.set(page.isEmpty() ? null : page.getLast());
			var runs = new LinkedHashSet<PipelineSource>();
			for (var id : page) {
				try {
					jobs.find(id).flatMap(job -> jobs.findPipelineJob(id)
							.map(link -> new PipelineSource(link.pipelineId(), job.repository()))).ifPresent(runs::add);
				} catch (RuntimeException exception) {
					// The fixture isolates one failed lookup, like the production scan isolates one run.
				}
			}
			runs.forEach(run -> advance.accept(run.pipeline(), run.source()));
			return null;
		}).when(lifecycle).scan(any());
		return new PipelineProgression(jobs, selector, runner, clock, lifecycle);
	}

	private record PipelineSource(PipelineId pipeline, RepositoryReference source) { }

	/** Selects {@link #RUNNER} unless no Runner is available. */
	static final class FixedRunnerSelector implements RunnerSelector {

		volatile boolean available = true;

		@Override
		public RunnerSelectionOutcome select(Job job) {
			return available
					? new RunnerSelectionOutcome.Selected(new JobDispatchContext(job.id(), RUNNER), "selected")
					: new RunnerSelectionOutcome.NoAvailableRunner(job.id(), "no healthy runner is registered");
		}
	}

	/** Records every dispatch and answers with a scripted result, accepting by {@link #RUNNER} by default. */
	static final class RecordingRunnerClient implements RunnerClient {

		final List<Job> dispatched = new CopyOnWriteArrayList<>();
		final List<Instant> deadlines = new CopyOnWriteArrayList<>();
		final List<JobId> cancellations = new CopyOnWriteArrayList<>();
		volatile Function<JobId, Boolean> onCancel = job -> false;
		volatile Function<Job, JobDispatchResult> answer =
				job -> JobDispatchResult.accepted(job.id(), RUNNER, "accepted");

		@Override
		public RunnerPingResult ping(String message) {
			throw new UnsupportedOperationException();
		}

		@Override
		public RunnerInfo getInfo() {
			throw new UnsupportedOperationException();
		}

		@Override
		public JobDispatchResult dispatchJob(Job job) {
			dispatched.add(job);
			return answer.apply(job);
		}

		@Override
		public JobDispatchResult dispatchJob(Job job, Instant deadline, boolean runDeadline) {
			deadlines.add(deadline);
			return dispatchJob(job);
		}

		@Override
		public boolean cancellationEnabled() { return true; }

		@Override
		public boolean cancelJob(JobId job, RunnerAssignment runner) {
			cancellations.add(job);
			return onCancel.apply(job);
		}

		List<String> dispatchedCommands() {
			var commands = new ArrayList<String>();
			dispatched.forEach(job -> commands.add(String.join(" ", job.execution().command())));
			return commands;
		}
	}

	/** Runs every task on the calling thread, so a test observes its effects deterministically. */
	static final class InlineExecutor extends AbstractExecutorService {

		private volatile boolean shutdown;

		@Override
		public void execute(Runnable command) {
			if (shutdown) {
				throw new RejectedExecutionException("executor is shut down");
			}
			command.run();
		}

		@Override
		public void shutdown() {
			shutdown = true;
		}

		@Override
		public List<Runnable> shutdownNow() {
			shutdown = true;
			return List.of();
		}

		@Override
		public boolean isShutdown() {
			return shutdown;
		}

		@Override
		public boolean isTerminated() {
			return shutdown;
		}

		@Override
		public boolean awaitTermination(long timeout, TimeUnit unit) {
			return true;
		}
	}
}
