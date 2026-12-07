package io.zeroyaml.controlplane.domain.pipeline;

import static io.zeroyaml.controlplane.domain.job.JobStatus.CANCELLED;
import static io.zeroyaml.controlplane.domain.job.JobStatus.CREATED;
import static io.zeroyaml.controlplane.domain.job.JobStatus.FAILED;
import static io.zeroyaml.controlplane.domain.job.JobStatus.QUEUED;
import static io.zeroyaml.controlplane.domain.job.JobStatus.RUNNING;
import static io.zeroyaml.controlplane.domain.job.JobStatus.SKIPPED;
import static io.zeroyaml.controlplane.domain.job.JobStatus.SUCCEEDED;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import io.zeroyaml.controlplane.domain.job.JobId;
import io.zeroyaml.controlplane.domain.job.JobStatus;
import io.zeroyaml.controlplane.domain.pipeline.PipelineSchedule.StepDecision;
import io.zeroyaml.controlplane.domain.pipeline.PipelineSchedule.StepState;

class PipelineScheduleTest {

	private static final StepDecision READY = new StepDecision.Ready();
	private static final StepDecision DISPATCHED = new StepDecision.Dispatched();
	private static final StepDecision RUNNING_DECISION = new StepDecision.Running();

	@Test
	void stepsWithoutDependenciesAreReadyTogether() {
		var schedule = PipelineSchedule.of(List.of(
				step("lint", CREATED),
				step("build", CREATED),
				step("docs", CREATED)));

		assertEquals(List.of(READY, READY, READY), schedule.decisions());
		assertFalse(schedule.isComplete());
	}

	@Test
	void aStepWaitsUntilEveryDependencySucceeded() {
		// build -> (unit, integration) -> package: a diamond.
		var waiting = PipelineSchedule.of(diamond(SUCCEEDED, SUCCEEDED, RUNNING, CREATED));
		assertEquals(List.of(settled(SUCCEEDED), settled(SUCCEEDED), RUNNING_DECISION,
				blocked("integration")), waiting.decisions());

		var released = PipelineSchedule.of(diamond(SUCCEEDED, SUCCEEDED, SUCCEEDED, CREATED));
		assertEquals(READY, released.decisions().get(3));
	}

	@Test
	void namesEveryPendingDependencyInDependencyOrder() {
		var schedule = PipelineSchedule.of(diamond(CREATED, CREATED, CREATED, CREATED));

		assertEquals(List.of(READY, blocked("build"), blocked("build"), blocked("unit", "integration")),
				schedule.decisions());
	}

	@ParameterizedTest
	@EnumSource(value = JobStatus.class, names = { "FAILED", "CANCELLED", "SKIPPED" })
	void aDependencyThatEndedWithoutSuccessSkipsItsDependentsTransitively(JobStatus outcome) {
		var schedule = PipelineSchedule.of(diamond(outcome, CREATED, CREATED, CREATED));

		assertEquals(List.of(settled(outcome), skip("build"), skip("build"), skip("unit", "integration")),
				schedule.decisions());
		assertTrue(schedule.isComplete());
	}

	@Test
	void aFailureSkipsOnlyItsDependentsAndLeavesIndependentStepsRunnable() {
		var schedule = PipelineSchedule.of(List.of(
				step("build", FAILED),
				step("lint", CREATED),
				step("test", CREATED, "build"),
				step("report", CREATED, "lint")));

		assertEquals(List.of(settled(FAILED), READY, skip("build"), blocked("lint")), schedule.decisions());
		assertFalse(schedule.isComplete());
	}

	@Test
	void aStepWithOneFailedAndOnePendingDependencyIsSkippedAtOnce() {
		var schedule = PipelineSchedule.of(diamond(SUCCEEDED, FAILED, RUNNING, CREATED));

		assertEquals(skip("unit"), schedule.decisions().get(3));
	}

	@Test
	void reportsAssignedRunningAndTerminalStepsAsTheyAre() {
		var schedule = PipelineSchedule.of(List.of(
				assigned("queued", QUEUED),
				assigned("running", RUNNING),
				step("succeeded", SUCCEEDED),
				step("failed", FAILED),
				step("cancelled", CANCELLED),
				step("skipped", SKIPPED)));

		assertEquals(List.of(DISPATCHED, RUNNING_DECISION, settled(SUCCEEDED), settled(FAILED), settled(CANCELLED),
				settled(SKIPPED)), schedule.decisions());
		assertFalse(schedule.isComplete());
	}

	@Test
	void aQueuedStepWithoutRunnerIsReadyOnlyWhenItsDependenciesSucceeded() {
		var released = PipelineSchedule.of(List.of(step("build", SUCCEEDED), step("test", QUEUED, "build")));
		assertEquals(READY, released.decisions().get(1));

		// A revised plan added build as a dependency while test waited for a Runner.
		var waiting = PipelineSchedule.of(List.of(step("build", RUNNING), step("test", QUEUED, "build")));
		assertEquals(blocked("build"), waiting.decisions().get(1));
		assertFalse(waiting.isComplete());
	}

	@Test
	void aQueuedStepWithoutRunnerWhoseDependencyEndedWithoutSuccessIsWithdrawnAndSkipsItsDependents() {
		var schedule = PipelineSchedule.of(List.of(
				step("build", FAILED),
				step("test", QUEUED, "build"),
				step("package", CREATED, "test")));

		assertEquals(List.of(settled(FAILED), withdraw("build"), skip("test")), schedule.decisions());
		assertTrue(schedule.isComplete());
	}

	@Test
	void aQueuedStepAssignedToARunnerIsNotRevisitedWhateverItsDependenciesShow() {
		// The Runner may already have received it, so only the Runner's reports decide it now.
		var schedule = PipelineSchedule.of(List.of(step("build", FAILED), assigned("test", QUEUED, "build")));

		assertEquals(DISPATCHED, schedule.decisions().get(1));
	}

	@Test
	void aDependencyThatNamesNoRecordedJobCanNeverSucceed() {
		var schedule = PipelineSchedule.of(List.of(
				step("build", SUCCEEDED),
				step("test", CREATED, "build", "missing")));

		assertEquals(skip("missing"), schedule.decisions().get(1));
	}

	@Test
	void aDependencyIsSatisfiedByItsOwnJobWhateverOtherJobsShareTheStepName() {
		// Two plans recorded a build Job each; test depends on the replacement only.
		var schedule = PipelineSchedule.of(List.of(
				step("build#1", RUNNING),
				step("build#2", SUCCEEDED),
				step("test", CREATED, "build#2")));

		assertEquals(READY, schedule.decisions().get(2));
	}

	@Test
	void plansThatOrderTheSameStepsDifferentlyDoNotWaitForEachOther() {
		// The first plan made build#1 depend on test; the revised plan made test depend on
		// the replacement build#2. Resolved by name, build#1 and test would wait for each other.
		var replacementPending = PipelineSchedule.of(List.of(
				step("build#1", CREATED, "test"),
				step("build#2", CREATED),
				step("test", CREATED, "build#2")));
		assertEquals(List.of(blocked("test"), READY, blocked("build#2")), replacementPending.decisions());

		var replacementSucceeded = PipelineSchedule.of(List.of(
				step("build#1", CREATED, "test"),
				step("build#2", SUCCEEDED),
				step("test", CREATED, "build#2")));
		assertEquals(List.of(blocked("test"), settled(SUCCEEDED), READY), replacementSucceeded.decisions());

		var testSucceeded = PipelineSchedule.of(List.of(
				step("build#1", CREATED, "test"),
				step("build#2", SUCCEEDED),
				step("test", SUCCEEDED, "build#2")));
		assertEquals(READY, testSucceeded.decisions().get(0));
	}

	@Test
	void skippingPropagatesWhateverOrderTheStepsAreSuppliedIn() {
		var schedule = PipelineSchedule.of(List.of(
				step("package", CREATED, "test"),
				step("test", CREATED, "build"),
				step("build", FAILED)));

		assertEquals(List.of(skip("test"), skip("build"), settled(FAILED)), schedule.decisions());
	}

	@Test
	void theSameRecordedStateAlwaysGivesTheSameDecisions() {
		var steps = diamond(SUCCEEDED, CREATED, CREATED, CREATED);

		assertEquals(PipelineSchedule.of(steps).decisions(), PipelineSchedule.of(new ArrayList<>(steps)).decisions());
	}

	@Test
	void aRunIsCompleteOnceEveryStepIsSettledSkippedOrWithdrawn() {
		assertTrue(PipelineSchedule.of(diamond(SUCCEEDED, SUCCEEDED, SUCCEEDED, SUCCEEDED)).isComplete());
		assertTrue(PipelineSchedule.of(diamond(SUCCEEDED, FAILED, SUCCEEDED, CREATED)).isComplete());
		assertFalse(PipelineSchedule.of(diamond(SUCCEEDED, FAILED, RUNNING, CREATED)).isComplete());
		assertFalse(PipelineSchedule.of(diamond(SUCCEEDED, SUCCEEDED, QUEUED, CREATED)).isComplete());
		assertTrue(PipelineSchedule.of(List.of()).isComplete());
	}

	@Test
	void copiesItsInputAndRejectsMissingOrRepeatedValues() {
		var dependencies = new ArrayList<>(List.of(id("build")));
		var state = new StepState(id("test"), dependencies, CREATED, false);
		dependencies.add(id("lint"));

		assertEquals(List.of(id("build")), state.dependsOn());
		assertThrows(UnsupportedOperationException.class,
				() -> PipelineSchedule.of(List.of(step("build", CREATED))).decisions().add(READY));
		assertThrows(NullPointerException.class, () -> PipelineSchedule.of(null));
		assertThrows(NullPointerException.class, () -> new StepState(null, List.of(), CREATED, false));
		assertThrows(NullPointerException.class, () -> new StepState(id("build"), null, CREATED, false));
		assertThrows(NullPointerException.class, () -> new StepState(id("build"), List.of(), null, false));
		assertThrows(IllegalArgumentException.class,
				() -> PipelineSchedule.of(List.of(step("build", CREATED), step("build", SUCCEEDED))));
	}

	private static List<StepState> diamond(JobStatus build, JobStatus unit, JobStatus integration,
			JobStatus packaging) {
		return List.of(
				step("build", build),
				step("unit", unit, "build"),
				step("integration", integration, "build"),
				step("package", packaging, "unit", "integration"));
	}

	/** A step whose Job is not assigned to a Runner; {@code job} and its dependencies are keys for {@link #id}. */
	private static StepState step(String job, JobStatus status, String... dependsOn) {
		return new StepState(id(job), ids(dependsOn), status, false);
	}

	private static StepState assigned(String job, JobStatus status, String... dependsOn) {
		return new StepState(id(job), ids(dependsOn), status, true);
	}

	private static JobId id(String key) {
		return new JobId(UUID.nameUUIDFromBytes(key.getBytes(StandardCharsets.UTF_8)));
	}

	private static List<JobId> ids(String... keys) {
		return Arrays.stream(keys).map(PipelineScheduleTest::id).toList();
	}

	private static StepDecision blocked(String... waitingOn) {
		return new StepDecision.Blocked(ids(waitingOn));
	}

	private static StepDecision skip(String... unsuccessful) {
		return new StepDecision.Skip(ids(unsuccessful));
	}

	private static StepDecision withdraw(String... unsuccessful) {
		return new StepDecision.Withdraw(ids(unsuccessful));
	}

	private static StepDecision settled(JobStatus status) {
		return new StepDecision.Settled(status);
	}
}
