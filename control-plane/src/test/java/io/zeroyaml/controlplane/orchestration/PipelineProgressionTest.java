package io.zeroyaml.controlplane.orchestration;

import static io.zeroyaml.controlplane.orchestration.OrchestrationTestDoubles.RUNNER;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.net.URI;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

import io.grpc.Status;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;

import io.zeroyaml.controlplane.domain.job.ExecutionDefinition;
import io.zeroyaml.controlplane.domain.job.Job;
import io.zeroyaml.controlplane.domain.job.JobFailure;
import io.zeroyaml.controlplane.domain.job.JobId;
import io.zeroyaml.controlplane.domain.job.JobStatus;
import io.zeroyaml.controlplane.domain.job.RepositoryReference;
import io.zeroyaml.controlplane.domain.job.RunnerAssignment;
import io.zeroyaml.controlplane.domain.pipeline.Pipeline;
import io.zeroyaml.controlplane.domain.pipeline.PipelineId;
import io.zeroyaml.controlplane.domain.pipeline.PipelineStep;
import io.zeroyaml.controlplane.execution.ExecutionTestSupport;
import io.zeroyaml.controlplane.execution.JobStore;
import io.zeroyaml.controlplane.execution.PipelineJobReference;
import io.zeroyaml.controlplane.orchestration.OrchestrationTestDoubles.FixedRunnerSelector;
import io.zeroyaml.controlplane.orchestration.OrchestrationTestDoubles.RecordingRunnerClient;
import io.zeroyaml.controlplane.runner.JobDispatchResult;
import io.zeroyaml.controlplane.runner.JobRejectionReason;
import io.zeroyaml.controlplane.runner.RunnerClientException;

/** Covers dependency-aware scheduling and how each dispatch outcome moves, keeps, or stops a pipeline. */
@ExtendWith(OutputCaptureExtension.class)
class PipelineProgressionTest {

	private static final Instant NOW = Instant.parse("2026-11-01T10:00:00Z");
	private static final RepositoryReference SOURCE = new RepositoryReference(
			URI.create("https://github.com/acme/app.git"), "0123456789abcdef0123456789abcdef01234567");
	private static final PipelineId PIPELINE = new PipelineId(UUID.fromString(
			"7d1f0e7c-3f65-4c69-9d33-4b8e5d2b7a10"));

	private final Clock clock = Clock.fixed(NOW, ZoneOffset.UTC);
	private final JobStore jobs = ExecutionTestSupport.inMemoryJobStore();
	private final FixedRunnerSelector selector = new FixedRunnerSelector();
	private final RecordingRunnerClient runner = new RecordingRunnerClient();
	private final PipelineProgression progression = new PipelineProgression(jobs, selector, runner, clock);

	@Test
	void recordsTheAssignmentBeforeTheRunnerIsCalled() {
		var steps = createPipeline();
		runner.answer = job -> {
			// A Runner may report RUNNING before it acknowledges; the assignment must already be there.
			var recorded = jobs.find(job.id()).orElseThrow();
			assertEquals(JobStatus.QUEUED, recorded.status());
			assertEquals(RUNNER, recorded.runnerAssignment().orElseThrow());
			return JobDispatchResult.accepted(job.id(), RUNNER, "accepted");
		};

		progression.advance(PIPELINE, SOURCE);

		assertEquals(List.of(steps.get(0)), dispatchedIds());
		assertEquals(JobStatus.CREATED, status(steps.get(1)));
	}

	@Test
	void keepsAJobQueuedWithoutAssignmentUntilARunnerIsAvailable() {
		var steps = createPipeline();
		selector.available = false;

		progression.advance(PIPELINE, SOURCE);

		assertEquals(JobStatus.QUEUED, status(steps.get(0)));
		assertTrue(job(steps.get(0)).runnerAssignment().isEmpty());
		assertTrue(runner.dispatched.isEmpty());

		selector.available = true;
		progression.advance(PIPELINE, SOURCE);

		assertEquals(List.of(steps.get(0)), dispatchedIds());
		assertEquals(RUNNER, job(steps.get(0)).runnerAssignment().orElseThrow());
	}

	@Test
	void retriesAQueuedJobAfterAControlPlaneRestart() {
		var steps = createPipeline();
		selector.available = false;
		progression.advance(PIPELINE, SOURCE);
		selector.available = true;

		new PipelineProgression(jobs, selector, runner, clock).retryQueued();

		assertEquals(List.of(steps.getFirst()), dispatchedIds());
	}

	@Test
	void aFailedRetryDoesNotBlockLaterJobs() {
		var store = mock(JobStore.class);
		var first = JobId.newId();
		var second = JobId.newId();
		when(store.findQueuedUnassignedAfter(null)).thenReturn(List.of(first, second));
		when(store.find(first)).thenThrow(new IllegalStateException("test failure"));
		when(store.find(second)).thenReturn(Optional.empty());

		new PipelineProgression(store, selector, runner, clock).retryQueued();

		verify(store).find(second);
	}

	@Test
	void keepsAJobQueuedWhenTheRunnerIsBusyAndAllowsRedelivery() {
		var steps = createPipeline();
		runner.answer = job -> JobDispatchResult.rejected(
				job.id(), JobRejectionReason.RUNNER_UNAVAILABLE, RUNNER, "runner is busy");

		progression.advance(PIPELINE, SOURCE);

		assertEquals(JobStatus.QUEUED, status(steps.get(0)));
		assertTrue(job(steps.get(0)).runnerAssignment().isEmpty());
		assertEquals(JobStatus.CREATED, status(steps.get(1)));
		runner.answer = job -> JobDispatchResult.accepted(job.id(), RUNNER, "accepted");
		progression.retryQueued();
		assertEquals(RUNNER, job(steps.get(0)).runnerAssignment().orElseThrow());
		assertEquals(2, runner.dispatched.size());
	}

	@Test
	void cancelsTheJobWhenAnotherRunnerProcessAcceptsIt() {
		var steps = createPipeline();
		runner.answer = job -> JobDispatchResult.accepted(
				job.id(), new RunnerAssignment("runner-1", "instance-2"), "accepted");

		progression.advance(PIPELINE, SOURCE);

		assertEquals(JobStatus.CANCELLED, status(steps.get(0)));
		assertEquals(JobStatus.SKIPPED, status(steps.get(1)));
	}

	@Test
	void cancelsTheJobWhenTheRunnerCannotEverRunIt() {
		var steps = createPipeline();
		runner.answer = job -> {
			throw new RunnerClientException(Status.Code.FAILED_PRECONDITION, "unsupported repository scheme", null);
		};

		progression.advance(PIPELINE, SOURCE);

		assertEquals(JobStatus.CANCELLED, status(steps.get(0)));
		assertEquals(JobStatus.SKIPPED, status(steps.get(1)));
	}

	@Test
	void keepsTheJobAssignedAndDoesNotResendItWhenTheDispatchOutcomeIsUnknown() {
		var steps = createPipeline();
		runner.answer = job -> {
			throw new RunnerClientException(Status.Code.DEADLINE_EXCEEDED, "deadline exceeded", null);
		};

		progression.advance(PIPELINE, SOURCE);
		progression.advance(PIPELINE, SOURCE);

		assertEquals(JobStatus.QUEUED, status(steps.get(0)));
		assertEquals(RUNNER, job(steps.get(0)).runnerAssignment().orElseThrow());
		assertEquals(JobStatus.CREATED, status(steps.get(1)));
		assertEquals(1, runner.dispatched.size());
	}

	@Test
	void aMalformedRunnerAnswerHoldsTheOtherReadyStepsForTheRetryScan() {
		var steps = createPipeline(step("lint"), step("build"), step("test", "build"));
		runner.answer = job -> {
			if (job.id().equals(steps.get(0))) {
				throw new IllegalStateException("Runner acknowledged a different job than the one dispatched");
			}
			return JobDispatchResult.accepted(job.id(), RUNNER, "accepted");
		};

		progression.advance(PIPELINE, SOURCE);

		assertEquals(List.of(steps.get(0)), dispatchedIds());
		assertEquals(JobStatus.QUEUED, status(steps.get(0)));
		assertEquals(RUNNER, job(steps.get(0)).runnerAssignment().orElseThrow());
		assertEquals(JobStatus.QUEUED, status(steps.get(1)));
		assertTrue(job(steps.get(1)).runnerAssignment().isEmpty());
		assertEquals(JobStatus.CREATED, status(steps.get(2)));

		progression.retryQueued();

		assertEquals(List.of(steps.get(0), steps.get(1)), dispatchedIds());
	}

	@Test
	void aJobStoreFailureForOneReadyStepDoesNotKeepIndependentStepsFromStarting() {
		var steps = createPipeline(step("lint"), step("build"));

		progressionWithFailingUpdate(steps.get(0)).advance(PIPELINE, SOURCE);

		assertEquals(List.of(steps.get(1)), dispatchedIds());
		assertEquals(JobStatus.CREATED, status(steps.get(0)));
	}

	@Test
	void aFailedSkipDoesNotKeepIndependentStepsFromStarting(CapturedOutput output) {
		var steps = createPipeline(step("build"), step("lint"), step("test", "build"), step("report", "lint"));
		progression.advance(PIPELINE, SOURCE);
		fail(steps.get(0));
		succeed(steps.get(1));

		progressionWithFailingUpdate(steps.get(2)).advanceAfter(steps.get(1));

		assertEquals(JobStatus.CREATED, status(steps.get(2)));
		assertEquals(List.of(steps.get(0), steps.get(1), steps.get(3)), dispatchedIds());
		assertFalse(output.getOut().contains("finished:"));
	}

	@Test
	void aFailedWithdrawalDoesNotKeepIndependentStepsFromStarting() {
		var steps = createPipeline(step("build"), step("test", "build"), step("docs"));
		var test = steps.get(1);
		queueUnassigned(test);
		jobs.update(steps.get(0), job -> { job.cancel(NOW); return job.status(); });

		progressionWithFailingUpdate(test).advance(PIPELINE, SOURCE);

		assertEquals(JobStatus.QUEUED, status(test));
		assertEquals(List.of(steps.get(2)), dispatchedIds());
	}

	@Test
	void anUnknownDispatchOutcomeEndsDispatchingForTheWholeRetryScan() {
		var first = createPipeline(step("lint")).getFirst();
		var otherSource = new RepositoryReference(SOURCE.location(), "89abcdef0123456789abcdef0123456789abcdef");
		var second = ExecutionTestSupport.jobCreation(jobs, clock)
				.createJobs(new Pipeline(PIPELINE, otherSource, List.of(step("lint")))).jobs().getFirst().jobId();
		selector.available = false;
		progression.advance(PIPELINE, SOURCE);
		progression.advance(PIPELINE, otherSource);
		selector.available = true;
		runner.answer = job -> {
			throw new RunnerClientException(Status.Code.UNAVAILABLE, "connection refused", null);
		};

		progression.retryQueued();

		assertEquals(1, runner.dispatched.size());
		var held = dispatchedIds().getFirst().equals(first) ? second : first;
		assertEquals(JobStatus.QUEUED, status(held));
		assertTrue(job(held).runnerAssignment().isEmpty());
	}

	@Test
	void everyRetryScanAttemptsAQueuedJob() {
		var build = createPipeline(step("build")).getFirst();
		runner.answer = job -> JobDispatchResult.rejected(
				job.id(), JobRejectionReason.RUNNER_UNAVAILABLE, RUNNER, "runner is busy");
		progression.advance(PIPELINE, SOURCE);

		progression.retryQueued();
		progression.retryQueued();
		progression.retryQueued();

		assertEquals(List.of(build, build, build, build), dispatchedIds());
	}

	@Test
	void aRefusalHoldsTheRetryScanEvenWhenClearingTheAssignmentFails() {
		var steps = createPipeline(step("lint"), step("build"));
		steps.forEach(this::queueUnassigned);
		var store = spy(jobs);
		var refused = new AtomicBoolean();
		doAnswer(update -> {
			if (refused.get()) {
				throw new IllegalStateException("assignment cleanup failed");
			}
			return update.callRealMethod();
		}).when(store).update(eq(steps.getFirst()), any());
		runner.answer = job -> {
			refused.set(true);
			return JobDispatchResult.rejected(job.id(), JobRejectionReason.RUNNER_UNAVAILABLE, RUNNER, "runner is busy");
		};

		new PipelineProgression(store, selector, runner, clock).retryQueued();

		assertEquals(List.of(steps.getFirst()), dispatchedIds());
		assertEquals(RUNNER, job(steps.getFirst()).runnerAssignment().orElseThrow());
		assertEquals(JobStatus.QUEUED, status(steps.getLast()));
		assertTrue(job(steps.getLast()).runnerAssignment().isEmpty());
	}

	@Test
	void aBusyRunnerIsAskedOnceAndTheRemainingReadyStepsWaitInOrder() {
		var steps = createPipeline(step("lint"), step("build"), step("docs"));
		runner.answer = job -> job.id().equals(steps.get(0))
				? JobDispatchResult.accepted(job.id(), RUNNER, "accepted")
				: JobDispatchResult.rejected(job.id(), JobRejectionReason.RUNNER_UNAVAILABLE, RUNNER, "runner is busy");

		progression.advance(PIPELINE, SOURCE);

		assertEquals(List.of(steps.get(0), steps.get(1)), dispatchedIds());
		for (var waiting : steps.subList(1, 3)) {
			assertEquals(JobStatus.QUEUED, status(waiting));
			assertTrue(job(waiting).runnerAssignment().isEmpty());
		}
	}

	@Test
	void anUnknownDispatchOutcomeHoldsTheOtherReadyStepsForTheRetryScan() {
		var steps = createPipeline(step("lint"), step("build"), step("docs"));
		runner.answer = job -> {
			throw new RunnerClientException(Status.Code.UNAVAILABLE, "connection refused", null);
		};

		progression.advance(PIPELINE, SOURCE);

		assertEquals(List.of(steps.get(0)), dispatchedIds());
		assertEquals(RUNNER, job(steps.get(0)).runnerAssignment().orElseThrow());
		for (var held : steps.subList(1, 3)) {
			assertEquals(JobStatus.QUEUED, status(held));
			assertTrue(job(held).runnerAssignment().isEmpty());
		}

		runner.answer = job -> JobDispatchResult.accepted(job.id(), RUNNER, "accepted");
		progression.retryQueued();

		assertEquals(steps, dispatchedIds());
	}

	@Test
	void anUnknownDispatchOutcomeStillHoldsStepsAfterAnAbandonedDispatchInTheSameCall() {
		var steps = createPipeline(step("lint"), step("build"), step("docs"), step("report", "lint"));
		runner.answer = job -> {
			throw new RunnerClientException(job.id().equals(steps.get(0))
					? Status.Code.INVALID_ARGUMENT : Status.Code.UNAVAILABLE, "test failure", null);
		};

		progression.advance(PIPELINE, SOURCE);

		assertEquals(List.of(steps.get(0), steps.get(1)), dispatchedIds());
		assertEquals(JobStatus.CANCELLED, status(steps.get(0)));
		assertEquals(JobStatus.QUEUED, status(steps.get(2)));
		assertTrue(job(steps.get(2)).runnerAssignment().isEmpty());
		assertEquals(JobStatus.SKIPPED, status(steps.get(3)));
	}

	@Test
	void anAssignedJobIsNotUpdatedAgainWhileItsDispatchIsOpen() {
		var steps = createPipeline(step("build"));
		progression.advance(PIPELINE, SOURCE);
		var store = spy(jobs);

		new PipelineProgression(store, selector, runner, clock).advance(PIPELINE, SOURCE);

		verify(store, never()).update(eq(steps.getFirst()), any());
	}

	@Test
	void dispatchesNothingWhileAStepRunsAndTheNextStepOnceItSucceeded() {
		var steps = createPipeline();
		progression.advance(PIPELINE, SOURCE);
		jobs.update(steps.get(0), job -> { job.start(RUNNER, NOW.plusSeconds(1)); return job.status(); });

		progression.advance(PIPELINE, SOURCE);
		assertEquals(1, runner.dispatched.size());

		jobs.update(steps.get(0), job -> { job.succeed(NOW.plusSeconds(2), 0); return job.status(); });
		progression.advanceAfter(steps.get(0));

		assertEquals(steps, dispatchedIds());
	}

	@Test
	void dispatchesIndependentStepsTogetherAndAJoinOnlyAfterEveryDependencySucceeded() {
		var steps = createPipeline(
				step("build"),
				step("unit", "build"),
				step("integration", "build"),
				step("package", "unit", "integration"));

		progression.advance(PIPELINE, SOURCE);
		assertEquals(List.of(steps.get(0)), dispatchedIds());

		succeed(steps.get(0));
		progression.advanceAfter(steps.get(0));
		assertEquals(List.of(steps.get(0), steps.get(1), steps.get(2)), dispatchedIds());
		assertEquals(JobStatus.CREATED, status(steps.get(3)));

		succeed(steps.get(1));
		progression.advanceAfter(steps.get(1));
		assertEquals(3, runner.dispatched.size(), "package must wait for integration");
		assertEquals(JobStatus.CREATED, status(steps.get(3)));

		succeed(steps.get(2));
		progression.advanceAfter(steps.get(2));
		assertEquals(steps, dispatchedIds());
	}

	@Test
	void startsEveryStepWithoutDependenciesInStepOrder() {
		var steps = createPipeline(step("lint"), step("build"), step("docs"));

		progression.advance(PIPELINE, SOURCE);
		progression.advance(PIPELINE, SOURCE);

		assertEquals(steps, dispatchedIds());
	}

	@Test
	void aFailedStepSkipsItsDependentsTransitivelyAndIndependentStepsKeepRunning() {
		var steps = createPipeline(
				step("build"),
				step("lint"),
				step("test", "build"),
				step("package", "test"),
				step("report", "lint"));
		progression.advance(PIPELINE, SOURCE);
		assertEquals(List.of(steps.get(0), steps.get(1)), dispatchedIds());

		fail(steps.get(0));
		progression.advanceAfter(steps.get(0));

		assertEquals(JobStatus.SKIPPED, status(steps.get(2)));
		assertEquals(JobStatus.SKIPPED, status(steps.get(3)));
		assertTrue(job(steps.get(3)).queuedAt().isEmpty());
		assertEquals(NOW, job(steps.get(3)).completedAt().orElseThrow());
		assertEquals(JobStatus.QUEUED, status(steps.get(1)));
		assertEquals(JobStatus.CREATED, status(steps.get(4)));

		succeed(steps.get(1));
		progression.advanceAfter(steps.get(1));

		assertEquals(List.of(steps.get(0), steps.get(1), steps.get(4)), dispatchedIds());
	}

	@Test
	void anAbandonedDispatchSkipsOnlyTheStepsThatDependOnIt() {
		var steps = createPipeline(step("build"), step("lint"), step("test", "build"), step("report", "lint"));
		runner.answer = job -> {
			if (job.id().equals(steps.get(0))) {
				throw new RunnerClientException(Status.Code.INVALID_ARGUMENT, "invalid job", null);
			}
			return JobDispatchResult.accepted(job.id(), RUNNER, "accepted");
		};

		progression.advance(PIPELINE, SOURCE);

		assertEquals(JobStatus.CANCELLED, status(steps.get(0)));
		assertEquals(JobStatus.SKIPPED, status(steps.get(2)));
		assertEquals(JobStatus.QUEUED, status(steps.get(1)));
		assertEquals(RUNNER, job(steps.get(1)).runnerAssignment().orElseThrow());
		assertEquals(JobStatus.CREATED, status(steps.get(3)));
	}

	@Test
	void recordingTheSameScheduleAgainChangesNothing() {
		var steps = createPipeline(step("build"), step("test", "build"));
		progression.advance(PIPELINE, SOURCE);
		fail(steps.get(0));
		progression.advanceAfter(steps.get(0));
		var skippedAt = job(steps.get(1)).completedAt().orElseThrow();

		new PipelineProgression(jobs, selector, runner, Clock.fixed(NOW.plusSeconds(60), ZoneOffset.UTC))
				.advance(PIPELINE, SOURCE);

		assertEquals(JobStatus.SKIPPED, status(steps.get(1)));
		assertEquals(skippedAt, job(steps.get(1)).completedAt().orElseThrow());
		assertEquals(1, runner.dispatched.size());
	}

	@Test
	void aQueuedUnassignedJobStillWaitsForItsRecordedPrerequisite() {
		var steps = createPipeline();
		var build = steps.getFirst();
		var test = steps.getLast();
		// V3 already allowed queued, unassigned Jobs before V4 backfilled their prerequisites.
		queueUnassigned(test);
		progression.retryQueued();

		assertEquals(List.of(build), dispatchedIds());
		assertEquals(JobStatus.QUEUED, status(test));
		assertTrue(job(test).runnerAssignment().isEmpty());

		succeed(build);
		progression.advanceAfter(build);

		assertEquals(List.of(build, test), dispatchedIds());
	}

	@Test
	void aQueuedJobWhoseDependencyFailsIsCancelledWithoutDispatchAndItsDependentsAreSkipped() {
		var steps = createPipeline(step("build"), step("test", "build"), step("package", "test"));
		var test = steps.get(1);
		queueUnassigned(test);
		progression.advance(PIPELINE, SOURCE);
		fail(steps.getFirst());
		progression.advanceAfter(steps.getFirst());

		assertEquals(List.of(steps.getFirst()), dispatchedIds());
		assertEquals(JobStatus.CANCELLED, status(test));
		assertEquals(NOW, job(test).completedAt().orElseThrow());
		assertEquals(JobStatus.SKIPPED, status(steps.getLast()));
	}

	@Test
	void revisedPlansThatOrderTheSameStepsDifferentlyDoNotWaitForEachOther() {
		// Reversing the graph creates distinct Jobs even when both commands are unchanged.
		var first = createPipeline(step("test"), step("build", "test"));
		var revised = createPipeline(step("build"), step("test", "build"));
		var test = first.get(0);
		var earlierBuild = first.get(1);
		var replacementBuild = revised.get(0);
		var replacementTest = revised.get(1);

		progression.advance(PIPELINE, SOURCE);
		assertEquals(2, dispatchedIds().size());
		assertTrue(dispatchedIds().containsAll(List.of(test, replacementBuild)));

		succeed(replacementBuild);
		progression.advanceAfter(replacementBuild);
		assertEquals(replacementTest, dispatchedIds().getLast());

		succeed(test);
		progression.advanceAfter(test);
		assertEquals(4, dispatchedIds().size());
		assertEquals(earlierBuild, dispatchedIds().getLast());
	}

	@Test
	void aRetryScanAdvancesEachPipelineRunOnce() {
		var steps = createPipeline(step("lint"), step("build"), step("docs"));
		selector.available = false;
		progression.advance(PIPELINE, SOURCE);
		selector.available = true;
		runner.answer = job -> JobDispatchResult.rejected(
				job.id(), JobRejectionReason.RUNNER_UNAVAILABLE, RUNNER, "runner is busy");

		progression.retryQueued();

		// One advance of the run, which stops at the first refusal, not one per queued Job.
		assertEquals(1, runner.dispatched.size());
		steps.forEach(id -> assertTrue(job(id).runnerAssignment().isEmpty()));
	}

	@Test
	void anAbandonedDispatchDoesNotRetryUnavailableJobsInTheSameCall() {
		var steps = createPipeline(step("lint"), step("build"), step("docs"));
		runner.answer = job -> {
			if (job.id().equals(steps.get(0))) {
				throw new RunnerClientException(Status.Code.INVALID_ARGUMENT, "invalid job", null);
			}
			return JobDispatchResult.rejected(
					job.id(), JobRejectionReason.RUNNER_UNAVAILABLE, RUNNER, "runner is busy");
		};

		progression.advance(PIPELINE, SOURCE);

		assertEquals(List.of(steps.get(0), steps.get(1)), dispatchedIds());
		assertEquals(JobStatus.CANCELLED, status(steps.get(0)));
		assertEquals(JobStatus.QUEUED, status(steps.get(1)));
		assertEquals(JobStatus.QUEUED, status(steps.get(2)));
	}

	@Test
	void theFinishedLogCountsSkippedSteps(CapturedOutput output) {
		var steps = createPipeline();
		progression.advance(PIPELINE, SOURCE);
		fail(steps.get(0));

		progression.advanceAfter(steps.get(0));

		assertTrue(output.getOut().contains("finished: 2 steps, 0 succeeded, 1 failed, 0 cancelled, 1 skipped"));
	}

	@Test
	void theFinishedLogCountsWhatWasRecordedWhenAStepIsCancelledBeforeItsSkip(CapturedOutput output) {
		var steps = createPipeline();
		progression.advance(PIPELINE, SOURCE);
		fail(steps.get(0));

		progressionAfterConcurrentChange(steps.get(1), job -> job.cancel(NOW)).advanceAfter(steps.get(0));

		assertEquals(JobStatus.CANCELLED, status(steps.get(1)));
		assertTrue(output.getOut().contains("finished: 2 steps, 0 succeeded, 1 failed, 1 cancelled, 0 skipped"));
	}

	@Test
	void aRunIsNotLoggedAsFinishedWhenAStepIsQueuedBeforeItsSkip(CapturedOutput output) {
		var steps = createPipeline();
		progression.advance(PIPELINE, SOURCE);
		fail(steps.get(0));

		progressionAfterConcurrentChange(steps.get(1), job -> job.queue(NOW)).advanceAfter(steps.get(0));

		assertEquals(JobStatus.QUEUED, status(steps.get(1)));
		assertFalse(output.getOut().contains("finished:"));
	}

	@Test
	void ignoresACompletedJobThatBelongsToNoPipeline() {
		var job = Job.create(SOURCE, new ExecutionDefinition(List.of("true"), "."), NOW);
		jobs.add(job);

		progression.advanceAfter(job.id());
		progression.advanceAfter(JobId.newId());

		assertTrue(runner.dispatched.isEmpty());
	}

	/** A progression for which one Job changes after the step statuses are first read, before decisions are recorded. */
	private PipelineProgression progressionAfterConcurrentChange(JobId changed, Consumer<Job> change) {
		var store = spy(jobs);
		var applied = new AtomicBoolean();
		doAnswer(call -> {
			var statuses = call.callRealMethod();
			if (applied.compareAndSet(false, true)) {
				jobs.update(changed, job -> { change.accept(job); return job.status(); });
			}
			return statuses;
		}).when(store).findPipelineStepStatuses(PIPELINE, SOURCE);
		return new PipelineProgression(store, selector, runner, clock);
	}

	/** A progression for which every update of one Job fails, as on a locked row. */
	private PipelineProgression progressionWithFailingUpdate(JobId failing) {
		var store = spy(jobs);
		doThrow(new IllegalStateException("test failure")).when(store).update(eq(failing), any());
		return new PipelineProgression(store, selector, runner, clock);
	}

	private void queueUnassigned(JobId id) {
		jobs.update(id, job -> { job.queue(NOW); return job.status(); }).orElseThrow();
	}

	/** The inferred Maven shape: {@code test} depends on {@code build}. */
	private List<JobId> createPipeline() {
		return createPipeline(step("build"), step("test", "build"));
	}

	private List<JobId> createPipeline(PipelineStep... steps) {
		var pipeline = new Pipeline(PIPELINE, SOURCE, List.of(steps));
		return ExecutionTestSupport.jobCreation(jobs, clock).createJobs(pipeline).jobs().stream()
				.map(PipelineJobReference::jobId).toList();
	}

	private static PipelineStep step(String name, String... dependsOn) {
		return new PipelineStep(name, new ExecutionDefinition(List.of("make", name), "."), List.of(dependsOn));
	}

	private void succeed(JobId id) {
		jobs.update(id, job -> {
			job.start(RUNNER, NOW.plusSeconds(1));
			job.succeed(NOW.plusSeconds(2), 0);
			return job.status();
		});
	}

	private void fail(JobId id) {
		jobs.update(id, job -> {
			job.start(RUNNER, NOW.plusSeconds(1));
			job.fail(new JobFailure("NON_ZERO_EXIT", "job command exited with status 1", 1), NOW.plusSeconds(2));
			return job.status();
		});
	}

	private List<JobId> dispatchedIds() {
		return runner.dispatched.stream().map(Job::id).toList();
	}

	private Job job(JobId id) {
		return jobs.find(id).orElseThrow();
	}

	private JobStatus status(JobId id) {
		return job(id).status();
	}
}
