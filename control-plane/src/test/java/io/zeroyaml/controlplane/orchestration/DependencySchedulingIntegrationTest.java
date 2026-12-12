package io.zeroyaml.controlplane.orchestration;

import static io.zeroyaml.controlplane.orchestration.OrchestrationTestDoubles.RUNNER;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.URI;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.jdbc.test.autoconfigure.AutoConfigureTestDatabase;
import org.springframework.boot.jdbc.test.autoconfigure.JdbcTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.context.ImportTestcontainers;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;

import io.zeroyaml.controlplane.PostgresTestContainer;
import io.zeroyaml.controlplane.domain.job.ExecutionDefinition;
import io.zeroyaml.controlplane.domain.job.Job;
import io.zeroyaml.controlplane.domain.job.JobId;
import io.zeroyaml.controlplane.domain.job.JobStatus;
import io.zeroyaml.controlplane.domain.job.RepositoryReference;
import io.zeroyaml.controlplane.domain.pipeline.Pipeline;
import io.zeroyaml.controlplane.domain.pipeline.PipelineId;
import io.zeroyaml.controlplane.domain.pipeline.PipelineStep;
import io.zeroyaml.controlplane.domain.pipeline.PipelineStatus;
import io.zeroyaml.controlplane.domain.pipeline.PipelineTrigger;
import io.zeroyaml.controlplane.runner.JobDispatchResult;
import io.zeroyaml.controlplane.runner.JobRejectionReason;
import io.zeroyaml.controlplane.runner.RunnerClientException;

import io.grpc.Status;
import io.zeroyaml.controlplane.execution.ExecutionTestSupport;
import io.zeroyaml.controlplane.execution.JobExecutionFailureReason;
import io.zeroyaml.controlplane.execution.JobExecutionStatusRecorder;
import io.zeroyaml.controlplane.execution.JobStatusReport;
import io.zeroyaml.controlplane.execution.JobStatusReportDecision;
import io.zeroyaml.controlplane.execution.JobStore;
import io.zeroyaml.controlplane.execution.PipelineJobReference;
import io.zeroyaml.controlplane.orchestration.OrchestrationTestDoubles.FixedRunnerSelector;
import io.zeroyaml.controlplane.orchestration.OrchestrationTestDoubles.RecordingRunnerClient;
import io.zeroyaml.controlplane.orchestration.PipelineRunSummary.JobOutcome;
import tools.jackson.databind.json.JsonMapper;

/**
 * Runs dependency-aware scheduling against the PostgreSQL Job store and the
 * real migrations: dependencies are read back from the database, Runner reports
 * drive the next scheduling decision, and skipped Jobs are committed. Only Runner
 * selection and the Runner transport are replaced.
 */
@JdbcTest
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@ImportTestcontainers(PostgresTestContainer.class)
@Import(DependencySchedulingIntegrationTest.JsonConfiguration.class)
@Transactional(propagation = Propagation.NOT_SUPPORTED)
class DependencySchedulingIntegrationTest {

	private static final Instant NOW = Instant.parse("2026-11-21T10:00:00.123456Z");
	private static final RepositoryReference SOURCE = new RepositoryReference(
			URI.create("https://example.test/acme/graph.git"), "fedcba9876543210fedcba9876543210fedcba98");
	private static final PipelineId PIPELINE = new PipelineId(UUID.fromString("3b0f6a52-8e1c-4e57-9a1d-0c2f4e6b8d71"));

	@Autowired private JdbcClient jdbc;
	@Autowired private TransactionTemplate transactions;
	@Autowired private JsonMapper json;

	private Instant currentTime = NOW;
	private final Clock clock = new Clock() {
		@Override public ZoneId getZone() { return ZoneOffset.UTC; }
		@Override public Clock withZone(ZoneId zone) { return Clock.fixed(currentTime, zone); }
		@Override public Instant instant() { return currentTime; }
	};
	private final FixedRunnerSelector selector = new FixedRunnerSelector();
	private final RecordingRunnerClient runner = new RecordingRunnerClient();
	private JobStore jobs;
	private PipelineProgression progression;
	private PipelineRunLifecycle lifecycle;
	private PipelineRunStore runs;
	private JobExecutionStatusRecorder recorder;

	@BeforeEach
	void startWithEmptyStore() {
		jdbc.sql("DELETE FROM job").update();
		jdbc.sql("DELETE FROM pipeline_run").update();
		restartControlPlane();
	}

	@Test
	void runsADiamondInDependencyOrderAcrossAControlPlaneRestart() {
		var steps = createPipeline(
				step("build"),
				step("unit", "build"),
				step("integration", "build"),
				step("package", "unit", "integration"));

		progression.advance(PIPELINE, SOURCE);
		assertEquals(List.of(steps.get(0)), dispatchedIds());

		succeed(steps.get(0));
		assertEquals(List.of(steps.get(0), steps.get(1), steps.get(2)), dispatchedIds());

		succeed(steps.get(1));
		assertEquals(JobStatus.CREATED, status(steps.get(3)));

		// Nothing about the graph is kept in memory: a new process schedules from the database alone.
		restartControlPlane();
		succeed(steps.get(2));
		assertEquals(List.of(steps.get(3)), dispatchedIds());

		succeed(steps.get(3));
		assertEquals(List.of(JobStatus.SUCCEEDED, JobStatus.SUCCEEDED, JobStatus.SUCCEEDED, JobStatus.SUCCEEDED),
				steps.stream().map(this::status).toList());
		var summary = lifecycle.summary(runId()).orElseThrow();
		assertEquals(PipelineStatus.SUCCEEDED, summary.status());
		assertNull(summary.failureCode());
	}

	@Test
	void summaryReadsTheRecordedTriggerAndJobOutcomesAfterRestart() {
		var pipeline = new Pipeline(PIPELINE, SOURCE,
				List.of(step("setup"), step("build", "setup"), step("test", "build")));
		var creation = ExecutionTestSupport.jobCreation(jobs, clock);
		var references = creation.createJobs(pipeline, PipelineTrigger.GITHUB_PUSH).jobs();
		var run = runId();
		assertEquals(0, creation.createJobs(pipeline).createdCount());
		currentTime = NOW.plusMillis(500);
		var pending = lifecycle.summary(run).orElseThrow();
		assertEquals(PipelineStatus.PENDING, pending.status());
		assertEquals(500, pending.durationMs());
		assertEquals(List.of(JobStatus.CREATED, JobStatus.CREATED, JobStatus.CREATED),
				pending.jobs().stream().map(JobOutcome::status).toList());

		progression.advance(PIPELINE, SOURCE);
		currentTime = NOW.plusSeconds(2);
		succeed(references.get(0).jobId());
		currentTime = NOW.plusMillis(4500);
		assertEquals(JobStatusReportDecision.APPLIED, recorder.record(JobStatusReport.failed(references.get(1).jobId(),
				RUNNER, NOW.plusSeconds(3), currentTime, 1, JobExecutionFailureReason.NON_ZERO_EXIT,
				"job command exited with status 1")).decision());

		restartControlPlane();
		currentTime = NOW.plusSeconds(60);
		assertEquals(new PipelineRunSummary(run, PipelineStatus.FAILED, null, "NON_ZERO_EXIT", SOURCE.revision(),
				PipelineTrigger.GITHUB_PUSH, 4500, List.of(
						new JobOutcome(references.get(0).jobId().value(), "setup", 1, JobStatus.SUCCEEDED, null, 0),
						new JobOutcome(references.get(1).jobId().value(), "build", 2, JobStatus.FAILED, "NON_ZERO_EXIT", 1),
						new JobOutcome(references.get(2).jobId().value(), "test", 3, JobStatus.SKIPPED, null, null))),
				lifecycle.summary(run).orElseThrow());
		assertTrue(lifecycle.summary(run + 1).isEmpty());
	}

	@Test
	void aFailedPrerequisiteCommitsSkippedDependentsWhileIndependentStepsComplete() {
		var steps = createPipeline(
				step("build"),
				step("lint"),
				step("unit", "build"),
				step("integration", "build"),
				step("package", "unit", "integration"),
				step("report", "lint"));
		progression.advance(PIPELINE, SOURCE);
		assertEquals(List.of(steps.get(0), steps.get(1)), dispatchedIds());

		succeed(steps.get(0));
		fail(steps.get(2));

		assertEquals(JobStatus.SKIPPED, status(steps.get(4)));
		assertEquals(JobStatus.QUEUED, status(steps.get(3)), "integration does not depend on unit");

		succeed(steps.get(3));
		succeed(steps.get(1));
		succeed(steps.get(5));

		assertEquals(List.of("SUCCEEDED", "SUCCEEDED", "FAILED", "SUCCEEDED", "SKIPPED", "SUCCEEDED"),
				jdbc.sql("SELECT status FROM job ORDER BY step_position").query(String.class).list());
		assertTrue(jdbc.sql("""
				SELECT queued_at IS NULL AND started_at IS NULL AND runner_id IS NULL AND completed_at IS NOT NULL
				FROM job WHERE step_name = 'package'
				""").query(Boolean.class).single());
		assertEquals(5, runner.dispatched.size(), "package must never be dispatched");
	}

	@Test
	void aFailedPrerequisiteInARevisedPlanDoesNotSkipTheEarlierPlansJobs() {
		var original = createPipeline(step("test"), step("package", "test"));
		var revised = createPipeline(step("build"), step("test", "build"), step("package", "test"));

		progression.advance(PIPELINE, SOURCE);
		restartControlPlane();
		fail(revised.getFirst());

		assertEquals(JobStatus.SKIPPED, status(revised.get(1)));
		assertEquals(JobStatus.SKIPPED, status(revised.getLast()));
		assertEquals(JobStatus.QUEUED, status(original.getFirst()));
		assertEquals(JobStatus.CREATED, status(original.getLast()));

		succeed(original.getFirst());
		assertEquals(List.of(original.getLast()), dispatchedIds());
		succeed(original.getLast());
		assertEquals(JobStatus.SUCCEEDED, status(original.getLast()));
	}

	@Test
	void aDurableCancellationReachesActiveWorkAndLeavesSuccessIntact() {
		var steps = createPipeline(step("setup"), step("build", "setup"), step("package", "build"));
		progression.advance(PIPELINE, SOURCE);
		succeed(steps.getFirst());
		start(steps.get(1));
		runner.onCancel = job -> true;
		var runId = runId();

		assertEquals(PipelineRunLifecycle.CancelResult.STOPPING, lifecycle.cancel(runId).orElseThrow());
		restartControlPlane();
		progression.retryQueued();

		assertEquals(List.of(steps.get(1)), runner.cancellations);
		assertEquals(List.of(), dispatchedIds());
		assertEquals(List.of(JobStatus.SUCCEEDED, JobStatus.RUNNING, JobStatus.CANCELLED),
				steps.stream().map(this::status).toList());
		assertEquals(PipelineRunLifecycle.CancelResult.STOPPING, lifecycle.cancel(runId).orElseThrow());

		recorder.record(JobStatusReport.failed(steps.get(1), RUNNER, NOW.plusSeconds(1), NOW.plusSeconds(2),
				null, JobExecutionFailureReason.CANCELLED, "execution cancelled"));
		assertEquals(PipelineStatus.CANCELLED, runs.find(runId).orElseThrow().status());
		assertEquals("USER_CANCELLED", runs.find(runId).orElseThrow().failureCode());
		assertEquals(PipelineRunLifecycle.CancelResult.FINISHED, lifecycle.cancel(runId).orElseThrow());
		progression.retryQueued();
		assertTrue(dispatchedIds().isEmpty());
	}

	@Test
	void timesOutAnUndispatchedRunAndPersistsItsReason() {
		var id = createPipeline(step("build")).getFirst();
		selector.available = false;
		progression.advance(PIPELINE, SOURCE);
		currentTime = NOW.plusSeconds(180);
		progression.retryQueued();

		assertEquals(JobStatus.CANCELLED, status(id));
		assertEquals(PipelineStatus.FAILED, runs.find(runId()).orElseThrow().status());
		assertEquals("RUN_TIMEOUT", runs.find(runId()).orElseThrow().failureCode());
		assertTrue(runner.cancellations.isEmpty());
	}

	@Test
	void sendsTheEarlierDeadlineAndSettlesAnUnreachableRunnerAfterCleanupGrace() {
		currentTime = NOW;
		var steps = createPipeline(step("build"), step("test", "build"));
		currentTime = NOW.plusSeconds(170);
		progression.advance(PIPELINE, SOURCE);
		assertEquals(List.of(NOW.plusSeconds(180)), runner.deadlines);
		runner.onCancel = id -> { throw new RunnerClientException(Status.Code.UNAVAILABLE, "offline", null); };

		currentTime = NOW.plusSeconds(180);
		progression.retryQueued();
		assertEquals(List.of(steps.getFirst()), runner.cancellations);
		assertEquals(JobStatus.QUEUED, status(steps.getFirst()));
		assertEquals(JobStatus.CANCELLED, status(steps.getLast()));
		currentTime = NOW.plusSeconds(240);
		progression.retryQueued();
		assertEquals(JobStatus.CANCELLED, status(steps.getFirst()));
		assertEquals("RUN_TIMEOUT", runs.find(runId()).orElseThrow().failureCode());
		assertEquals(List.of(steps.getFirst()), dispatchedIds());
	}

	@Test
	void boundsRefusalsAcrossRestartWithoutRetryingSuccessfulJobs() {
		var steps = createPipeline(step("setup"), step("build", "setup"), step("package", "build"));
		progression.advance(PIPELINE, SOURCE);
		runner.answer = job -> JobDispatchResult.rejected(job.id(), JobRejectionReason.RUNNER_UNAVAILABLE, RUNNER, "busy");
		succeed(steps.getFirst());
		assertEquals(1, runs.dispatch(steps.get(1)).attempts());

		restartControlPlane();
		currentTime = NOW.plusSeconds(4);
		progression.retryQueued();
		assertTrue(dispatchedIds().isEmpty());
		currentTime = NOW.plusSeconds(5);
		progression.retryQueued();
		progression.retryQueued();

		assertEquals(List.of(steps.get(1)), dispatchedIds());
		assertEquals(2, runs.dispatch(steps.get(1)).attempts());
		assertEquals(JobStatus.SUCCEEDED, status(steps.getFirst()));
		assertEquals(JobStatus.CANCELLED, status(steps.get(1)));
		assertEquals(JobStatus.SKIPPED, status(steps.getLast()));
		assertEquals(PipelineStatus.FAILED, runs.find(runId()).orElseThrow().status());
		assertEquals("DISPATCH_RETRIES_EXHAUSTED", runs.find(runId()).orElseThrow().failureCode());
	}

	@Test
	void preservesAReportedJobTimeoutAndSkipsTheDependentJob() {
		var steps = createPipeline(step("build"), step("test", "build"));
		progression.advance(PIPELINE, SOURCE);
		start(steps.getFirst());
		currentTime = NOW.plusSeconds(30);
		var outcome = recorder.record(JobStatusReport.failed(steps.getFirst(), RUNNER,
				NOW.plusSeconds(1), currentTime, null, JobExecutionFailureReason.TIMEOUT, "execution deadline exceeded"));

		assertEquals(JobStatusReportDecision.APPLIED, outcome.decision());
		assertEquals(JobStatus.FAILED, status(steps.getFirst()));
		assertEquals(JobStatus.SKIPPED, status(steps.getLast()));
		assertEquals(List.of(steps.getFirst()), dispatchedIds());
		assertEquals(PipelineStatus.FAILED, runs.find(runId()).orElseThrow().status());
		assertEquals("TIMEOUT", runs.find(runId()).orElseThrow().failureCode());
	}

	@Test
	void expiresAJobWithAnUncertainDispatchWithoutRunningItAgain() {
		var steps = createPipeline(step("build"), step("test", "build"));
		runner.answer = job -> { throw new RunnerClientException(Status.Code.DEADLINE_EXCEEDED, "no acknowledgement", null); };
		progression.advance(PIPELINE, SOURCE);
		assertEquals(List.of(NOW.plusSeconds(30)), runner.deadlines);
		currentTime = NOW.plusSeconds(89);
		progression.retryQueued();
		assertEquals(JobStatus.QUEUED, status(steps.getFirst()));
		currentTime = NOW.plusSeconds(90);
		progression.retryQueued();

		assertEquals(List.of(steps.getFirst()), dispatchedIds());
		assertEquals(JobStatus.CANCELLED, status(steps.getFirst()));
		assertEquals(JobStatus.SKIPPED, status(steps.getLast()));
		assertEquals("EXECUTION_UNCONFIRMED", runs.find(runId()).orElseThrow().failureCode());
		assertEquals("EXECUTION_UNCONFIRMED", lifecycle.summary(runId()).orElseThrow().jobs().getFirst().failureCode());
	}

	@Test
	void shorterRunnerTimeoutDoesNotBecomeRunTimeoutWhenDeadlinesMatch() {
		verifyTimeoutCause(185, JobExecutionFailureReason.TIMEOUT, "TIMEOUT");
	}

	@Test
	void timeoutReportedAtRunDeadlineRetainsRunTimeoutCause() {
		verifyTimeoutCause(175, JobExecutionFailureReason.RUN_TIMEOUT, "RUN_TIMEOUT");
	}

	private void verifyTimeoutCause(int completedSeconds, JobExecutionFailureReason cause, String expected) {
		var id = createPipeline(step("build")).getFirst();
		currentTime = NOW.plusSeconds(170);
		progression.advance(PIPELINE, SOURCE);
		var started = currentTime.plusSeconds(1);
		recorder.record(JobStatusReport.running(id, RUNNER, started));
		currentTime = NOW.plusSeconds(completedSeconds);
		recorder.record(JobStatusReport.failed(id, RUNNER, started, currentTime, null,
				cause, "execution deadline exceeded"));
		assertEquals(NOW.plusSeconds(180), runs.dispatch(id).deadline());
		assertEquals(expected, runs.find(runId()).orElseThrow().failureCode());
	}

	@Test
	void capacityWaitsOutliveTheRetryBudgetAndResumeWhenTheSlotIsFree() {
		var steps = createPipeline(step("build"), step("lint"));
		var busy = new java.util.concurrent.atomic.AtomicBoolean(true);
		runner.answer = job -> job.id().equals(steps.get(1)) && busy.get()
				? JobDispatchResult.rejected(job.id(), JobRejectionReason.AT_CAPACITY, RUNNER, "one slot occupied")
				: JobDispatchResult.accepted(job.id(), RUNNER, "accepted");
		progression.advance(PIPELINE, SOURCE);
		for (int attempt = 1; attempt <= 5; attempt++) {
			currentTime = NOW.plusSeconds(attempt * 5);
			progression.retryQueued();
			assertEquals(JobStatus.QUEUED, status(steps.get(1)));
			assertEquals(0, runs.dispatch(steps.get(1)).attempts());
		}
		busy.set(false);
		currentTime = NOW.plusSeconds(30);
		succeed(steps.getFirst());
		assertTrue(jobs.find(steps.get(1)).orElseThrow().runnerAssignment().isPresent());
		succeed(steps.get(1));
		assertEquals(PipelineStatus.SUCCEEDED, runs.find(runId()).orElseThrow().status());
	}

	@Test
	void quarantineHoldsDispatchWithinTheRunDeadline() {
		var id = createPipeline(step("build")).getFirst();
		runner.answer = job -> JobDispatchResult.rejected(job.id(), JobRejectionReason.QUARANTINED, RUNNER, "cleanup pending");
		progression.advance(PIPELINE, SOURCE);
		assertEquals(JobStatus.QUEUED, status(id));
		assertEquals(0, runs.dispatch(id).attempts());
		currentTime = NOW.plusSeconds(180);
		progression.retryQueued();
		assertEquals("RUN_TIMEOUT", runs.find(runId()).orElseThrow().failureCode());
	}

	@Test
	void capacityWaitingNearTheDeadlineEndsAsRunTimeout() {
		var id = createPipeline(step("build")).getFirst();
		runner.answer = job -> JobDispatchResult.rejected(job.id(), JobRejectionReason.AT_CAPACITY, RUNNER, "busy");
		currentTime = NOW.plusSeconds(179);
		progression.advance(PIPELINE, SOURCE);
		assertEquals(JobStatus.QUEUED, status(id));
		currentTime = NOW.plusSeconds(180);
		progression.retryQueued();
		assertEquals("RUN_TIMEOUT", runs.find(runId()).orElseThrow().failureCode());
	}

	@Test
	void expiredAdmissionAndConfirmedLostReportsHaveTimeoutReasons() {
		var id = createPipeline(step("build")).getFirst();
		runner.answer = job -> JobDispatchResult.rejected(job.id(), JobRejectionReason.DEADLINE_EXPIRED, RUNNER, "expired");
		progression.advance(PIPELINE, SOURCE);
		assertEquals("JOB_TIMEOUT", runs.find(runId()).orElseThrow().failureCode());
	}

	@Test
	void confirmedJobWithoutReportsEndsWithJobTimeout() {
		var id = createPipeline(step("build")).getFirst();
		progression.advance(PIPELINE, SOURCE);
		currentTime = NOW.plusSeconds(90);
		progression.retryQueued();
		assertEquals("JOB_TIMEOUT", runs.find(runId()).orElseThrow().failureCode());
	}

	@Test
	void cancellationSignalsHaveAPersistedCooldown() {
		var id = createPipeline(step("build")).getFirst();
		progression.advance(PIPELINE, SOURCE);
		runner.onCancel = job -> true;
		lifecycle.cancel(runId());
		progression.retryQueued();
		progression.retryQueued();
		assertEquals(1, runner.cancellations.size());
		currentTime = NOW.plusSeconds(30);
		progression.retryQueued();
		assertEquals(2, runner.cancellations.size());
	}

	private long runId() {
		return jdbc.sql("SELECT id FROM pipeline_run").query(Long.class).single();
	}

	private void restartControlPlane() {
		jobs = ExecutionTestSupport.jdbcJobStore(jdbc, transactions, json);
		runs = new PipelineRunStore(jdbc, transactions);
		lifecycle = new PipelineRunLifecycle(runs, jobs, runner,
				new PipelineRunProperties(Duration.ofSeconds(30), Duration.ofMinutes(3), 2), clock);
		progression = new PipelineProgression(jobs, selector, runner, clock, lifecycle);
		recorder = ExecutionTestSupport.statusRecorder(jobs, progression::advanceAfter);
		runner.dispatched.clear();
	}

	private List<JobId> createPipeline(PipelineStep... steps) {
		return ExecutionTestSupport.jobCreation(jobs, clock)
				.createJobs(new Pipeline(PIPELINE, SOURCE, List.of(steps))).jobs().stream()
				.map(PipelineJobReference::jobId).toList();
	}

	private void succeed(JobId id) {
		start(id);
		assertEquals(JobStatusReportDecision.APPLIED, recorder.record(
				JobStatusReport.succeeded(id, RUNNER, NOW.plusSeconds(1), NOW.plusSeconds(2), 0)).decision());
	}

	private void fail(JobId id) {
		start(id);
		assertEquals(JobStatusReportDecision.APPLIED, recorder.record(JobStatusReport.failed(id, RUNNER,
				NOW.plusSeconds(1), NOW.plusSeconds(2), 1, JobExecutionFailureReason.NON_ZERO_EXIT,
				"job command exited with status 1")).decision());
	}

	private void start(JobId id) {
		assertEquals(JobStatusReportDecision.APPLIED,
				recorder.record(JobStatusReport.running(id, RUNNER, NOW.plusSeconds(1))).decision());
	}

	private List<JobId> dispatchedIds() {
		return runner.dispatched.stream().map(Job::id).toList();
	}

	private JobStatus status(JobId id) {
		return jobs.find(id).orElseThrow().status();
	}

	private static PipelineStep step(String name, String... dependsOn) {
		return new PipelineStep(name, new ExecutionDefinition(List.of("make", name), "."), List.of(dependsOn));
	}

	@TestConfiguration
	static class JsonConfiguration {
		@Bean JsonMapper jsonMapper() { return JsonMapper.builder().build(); }
	}
}
