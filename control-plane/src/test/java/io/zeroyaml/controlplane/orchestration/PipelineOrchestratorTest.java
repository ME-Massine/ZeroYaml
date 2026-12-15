package io.zeroyaml.controlplane.orchestration;

import static io.zeroyaml.controlplane.orchestration.OrchestrationTestDoubles.RUNNER;
import static io.zeroyaml.controlplane.orchestration.OrchestrationTestDoubles.progression;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.net.URI;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.LoggerFactory;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;

import io.zeroyaml.controlplane.domain.event.RepositoryPushEvent;
import io.zeroyaml.controlplane.domain.job.Job;
import io.zeroyaml.controlplane.domain.job.JobId;
import io.zeroyaml.controlplane.domain.job.JobStatus;
import io.zeroyaml.controlplane.domain.job.RepositoryReference;
import io.zeroyaml.controlplane.domain.job.RunnerAssignment;
import io.zeroyaml.controlplane.domain.pipeline.inference.RepositorySnapshot;
import io.zeroyaml.controlplane.domain.repository.BranchName;
import io.zeroyaml.controlplane.domain.repository.CommitSha;
import io.zeroyaml.controlplane.domain.repository.RepositoryConnection;
import io.zeroyaml.controlplane.domain.repository.RepositoryIdentity;
import io.zeroyaml.controlplane.domain.repository.SecretReference;
import io.zeroyaml.controlplane.domain.repository.WebhookConfiguration;
import io.zeroyaml.controlplane.execution.ExecutionTestSupport;
import io.zeroyaml.controlplane.execution.JobExecutionFailureReason;
import io.zeroyaml.controlplane.execution.JobExecutionStatusRecorder;
import io.zeroyaml.controlplane.execution.JobStatusReport;
import io.zeroyaml.controlplane.execution.JobStatusReportDecision;
import io.zeroyaml.controlplane.execution.JobStore;
import io.zeroyaml.controlplane.orchestration.GitHubCheckRuns.PreflightOutcome;
import io.zeroyaml.controlplane.orchestration.OrchestrationTestDoubles.FixedRunnerSelector;
import io.zeroyaml.controlplane.orchestration.OrchestrationTestDoubles.InlineExecutor;
import io.zeroyaml.controlplane.orchestration.OrchestrationTestDoubles.RecordingRunnerClient;

/**
 * Drives the first supported scenario through the Control Plane: a push for a
 * connected Maven repository produces ordered Jobs, each step is dispatched to
 * the assigned Runner only after the step it depends on succeeded, and Runner
 * reports bring every Job to its terminal state. Only the repository provider, Runner
 * selection, and the Runner transport are replaced.
 */
class PipelineOrchestratorTest {

	private static final Instant NOW = Instant.parse("2026-11-01T10:00:00Z");
	private static final RepositoryIdentity REPOSITORY = RepositoryIdentity.github("acme", "app");
	private static final CommitSha REVISION = new CommitSha("0123456789abcdef0123456789abcdef01234567");
	private static final URI LOCATION = URI.create("https://github.com/acme/app.git");
	private static final RepositoryReference SOURCE = new RepositoryReference(LOCATION, REVISION.value());
	private static final String BUILD = "sh mvnw --batch-mode -DskipTests package";
	private static final String TEST = "sh mvnw --batch-mode test";

	private final Clock clock = Clock.fixed(NOW, ZoneOffset.UTC);
	private final JobStore jobs = ExecutionTestSupport.inMemoryJobStore();
	private final FixedRunnerSelector selector = new FixedRunnerSelector();
	private final RecordingRunnerClient runner = new RecordingRunnerClient();
	private final StubRepositorySource source = new StubRepositorySource();
	private final Map<RepositoryIdentity, RepositoryConnection> connections = new HashMap<>();
	private final GitHubCheckRuns checks = mock(GitHubCheckRuns.class);
	private final InlineExecutor worker = new InlineExecutor();
	private final PipelineOrchestrator orchestrator = new PipelineOrchestrator(
			identity -> Optional.ofNullable(connections.get(identity)),
			source,
			ExecutionTestSupport.jobCreation(jobs, clock),
			progression(jobs, selector, runner, clock),
			checks, worker, clock);
	private final JobExecutionStatusRecorder recorder =
			ExecutionTestSupport.statusRecorder(jobs, orchestrator);

	@Test
	void recordsChecksOnlyForAcceptedPushesAndLinksTheirPlans() {
		var ignored = push("delivery-ignored");
		orchestrator.handle(ignored);
		verify(checks, never()).record(ignored);

		connect(true);
		var skipped = push("delivery-skipped");
		var skippedCheck = UUID.randomUUID();
		when(checks.record(skipped)).thenReturn(skippedCheck);
		source.paths = Set.of("README.md");
		orchestrator.handle(skipped);
		verify(checks).finishPreflight(skippedCheck, PreflightOutcome.UNSUPPORTED);

		var accepted = push("delivery-accepted");
		var acceptedCheck = UUID.randomUUID();
		when(checks.record(accepted)).thenReturn(acceptedCheck);
		source.paths = Set.of("pom.xml");
		orchestrator.handle(accepted);
		verify(checks).link(eq(acceptedCheck), any());
		assertEquals(1, runner.dispatched.size());
	}

	@Test
	void finishesTheCheckWhenRecordingJobsFailsUnexpectedly() {
		connect(true);
		source.paths = Set.of("pom.xml");
		var failing = mock(JobStore.class);
		when(failing.findPipelineStepStatuses(any(), any())).thenThrow(new IllegalStateException("database timeout"));
		var failed = new PipelineOrchestrator(identity -> Optional.ofNullable(connections.get(identity)), source,
				ExecutionTestSupport.jobCreation(failing, clock), progression(jobs, selector, runner, clock),
				checks, worker, clock);
		var push = push("delivery-1");
		var check = UUID.randomUUID();
		when(checks.record(push)).thenReturn(check);

		failed.handle(push);

		verify(checks).finishPreflight(check, PreflightOutcome.INTERNAL_ERROR);
		assertTrue(runner.dispatched.isEmpty());
	}

	@Test
	void finishesTheCheckWhenTheConnectionIsLostBeforeARateLimitRetry() {
		connect(true);
		source.rateLimited = true;
		var retryClock = mock(Clock.class);
		when(retryClock.instant()).thenReturn(NOW);
		var retrying = new PipelineOrchestrator(identity -> Optional.ofNullable(connections.get(identity)), source,
				ExecutionTestSupport.jobCreation(jobs, clock), progression(jobs, selector, runner, clock),
				checks, worker, retryClock);
		var push = push("delivery-rate");
		var check = UUID.randomUUID();
		when(checks.record(push)).thenReturn(check);
		retrying.handle(push);
		verify(checks).awaitRetry(check, Duration.ofMinutes(1));

		connections.clear();
		when(retryClock.instant()).thenReturn(NOW.plusSeconds(60));
		retrying.retryQueued();

		verify(checks).finishPreflight(check, PreflightOutcome.INSPECTION_FAILED);
	}

	@Test
	void runsBuildThenTestOnTheAssignedRunnerAndRecordsSuccess() {
		connect(true);
		source.paths = Set.of("pom.xml", "mvnw", "README.md");

		orchestrator.handle(push("delivery-1"));

		assertEquals(List.of(BUILD), runner.dispatchedCommands());
		var build = runner.dispatched.getFirst();
		assertEquals(SOURCE, build.repository());
		assertEquals(JobStatus.QUEUED, job(build.id()).status());
		assertEquals(RUNNER, job(build.id()).runnerAssignment().orElseThrow());

		succeed(build.id());

		assertEquals(List.of(BUILD, TEST), runner.dispatchedCommands());
		var test = runner.dispatched.get(1);
		succeed(test.id());

		assertEquals(JobStatus.SUCCEEDED, job(build.id()).status());
		assertEquals(JobStatus.SUCCEEDED, job(test.id()).status());
		assertEquals(0, job(test.id()).exit().getAsInt());
		assertEquals(2, runner.dispatched.size());
	}

	@Test
	void aFailingCommandFailsItsJobWithTheReasonAndSkipsTheStepsThatDependOnIt() {
		connect(true);
		source.paths = Set.of("pom.xml", "mvnw");
		orchestrator.handle(push("delivery-1"));
		var build = runner.dispatched.getFirst().id();

		recorder.record(JobStatusReport.running(build, RUNNER, NOW.plusSeconds(1)));
		recorder.record(JobStatusReport.failed(build, RUNNER, NOW.plusSeconds(1), NOW.plusSeconds(2), 1,
				JobExecutionFailureReason.NON_ZERO_EXIT, "job command exited with status 1"));

		var failed = job(build);
		assertEquals(JobStatus.FAILED, failed.status());
		assertEquals("NON_ZERO_EXIT", failed.failure().orElseThrow().code());
		assertEquals("job command exited with status 1", failed.failure().orElseThrow().message());
		assertEquals(1, failed.exit().getAsInt());
		var test = job(stepJob("test"));
		assertEquals(JobStatus.SKIPPED, test.status());
		assertTrue(test.queuedAt().isEmpty());
		assertTrue(test.runnerAssignment().isEmpty());
		assertEquals(1, runner.dispatched.size());
	}

	@Test
	void usesTheMavenCommandWhenTheRepositoryHasNoWrapper() {
		connect(true);
		source.paths = Set.of("pom.xml");

		orchestrator.handle(push("delivery-1"));

		assertEquals(List.of("mvn --batch-mode -DskipTests package"), runner.dispatchedCommands());
	}

	@Test
	void aRedeliveredPushNeitherRecordsNorDispatchesAgain() {
		connect(true);
		source.paths = Set.of("pom.xml", "mvnw");

		orchestrator.handle(push("delivery-1"));
		orchestrator.handle(push("delivery-1"));

		assertEquals(1, runner.dispatched.size());
		assertEquals(2, jobs.findBySource(SOURCE).size());
	}

	@Test
	void aReportFromAnotherRunnerProcessCannotClaimTheDispatchedJob() {
		connect(true);
		source.paths = Set.of("pom.xml", "mvnw");
		orchestrator.handle(push("delivery-1"));
		var build = runner.dispatched.getFirst().id();

		var outcome = recorder.record(JobStatusReport.succeeded(
				build, new RunnerAssignment("runner-2", "instance-9"), NOW.plusSeconds(1), NOW.plusSeconds(2), 0));

		assertEquals(JobStatusReportDecision.CONFLICT, outcome.decision());
		assertEquals(JobStatus.QUEUED, job(build).status());
		assertEquals(RUNNER, job(build).runnerAssignment().orElseThrow());
		assertEquals(1, runner.dispatched.size());
	}

	@Test
	void ignoresAPushForARepositoryThatIsNotConnectedOrNotActive() {
		source.paths = Set.of("pom.xml");
		orchestrator.handle(push("delivery-1"));

		connect(false);
		orchestrator.handle(push("delivery-2"));

		assertEquals(0, source.reads.get());
		assertTrue(jobs.findBySource(SOURCE).isEmpty());
		assertTrue(runner.dispatched.isEmpty());
	}

	@Test
	void recordsNoJobForAnUnsupportedOrUnreadableRepository() {
		connect(true);
		source.paths = Set.of("package.json");
		orchestrator.handle(push("delivery-1"));

		source.unavailable = true;
		assertDoesNotThrow(() -> orchestrator.handle(push("delivery-2")));

		assertTrue(jobs.findBySource(SOURCE).isEmpty());
		assertTrue(runner.dispatched.isEmpty());
	}

	@ParameterizedTest
	@ValueSource(strings = {"http:///acme/app.git", "https:acme/app.git", "https://:443/acme/app.git"})
	void rejectsHostlessRemoteSourceBeforeRecordingOrDispatchingJobs(String location) {
		connect(true);
		source.paths = Set.of("pom.xml");
		source.location = URI.create(location);

		orchestrator.handle(push("delivery-hostless-source"));

		assertTrue(runner.dispatched.isEmpty());
		assertTrue(jobs.findBySource(new RepositoryReference(source.location, REVISION.value())).isEmpty());
	}

	@Test
	void retriesRateLimitedPushAfterTheRequestedDelay() {
		connect(true);
		source.paths = Set.of("pom.xml");
		source.rateLimited = true;
		var retryClock = mock(Clock.class);
		when(retryClock.instant()).thenReturn(NOW);
		var retrying = new PipelineOrchestrator(identity -> Optional.ofNullable(connections.get(identity)), source,
				ExecutionTestSupport.jobCreation(jobs, clock), progression(jobs, selector, runner, clock),
				checks, worker, retryClock);

		retrying.handle(push("delivery-rate"));
		retrying.retryQueued();
		assertEquals(1, source.reads.get());
		source.rateLimited = false;
		when(retryClock.instant()).thenReturn(NOW.plusSeconds(60));
		retrying.retryQueued();
		assertEquals(2, source.reads.get());
		assertEquals(1, runner.dispatched.size());
	}

	@Test
	void failedPlanValidationDoesNotDispatchOrInterruptTheRetryScan() {
		connect(true);
		var rejectedLocation = URI.create("file://nas/acme/app");
		var rejectedSource = new RepositoryReference(rejectedLocation, REVISION.value());
		var retrySource = mock(RepositorySource.class);
		when(retrySource.location(REPOSITORY)).thenReturn(LOCATION, LOCATION, LOCATION,
				URI.create("relative/path"), rejectedLocation, LOCATION);
		when(retrySource.rootSnapshot(REPOSITORY, REVISION))
				.thenThrow(
						new RepositoryRateLimitedException("rate limited", Duration.ofMinutes(1)),
						new RepositoryRateLimitedException("rate limited", Duration.ofMinutes(1)),
						new RepositoryRateLimitedException("rate limited", Duration.ofMinutes(1)))
				.thenReturn(new RepositorySnapshot(Set.of("pom.xml")));
		var retryClock = mock(Clock.class);
		when(retryClock.instant()).thenReturn(NOW);
		var progression = spy(progression(jobs, selector, runner, clock));
		var retrying = new PipelineOrchestrator(identity -> Optional.ofNullable(connections.get(identity)), retrySource,
				ExecutionTestSupport.jobCreation(jobs, clock), progression, checks, worker, retryClock);
		retrying.handle(push("delivery-malformed-source"));
		retrying.handle(push("delivery-unsupported-plan"));
		retrying.handle(push("delivery-valid"));
		assertTrue(runner.dispatched.isEmpty());

		when(retryClock.instant()).thenReturn(NOW.plusSeconds(60));
		var logger = (Logger) LoggerFactory.getLogger(PipelineOrchestrator.class);
		var appender = new ListAppender<ILoggingEvent>();
		appender.start();
		logger.addAppender(appender);
		try {
			retrying.retryQueued();
		} finally {
			logger.detachAppender(appender);
			appender.stop();
		}

		assertTrue(jobs.findBySource(rejectedSource).isEmpty());
		assertEquals(List.of(SOURCE), runner.dispatched.stream().map(Job::repository).toList());
		verify(progression).retryQueued();
		assertTrue(appender.list.stream().anyMatch(event -> event.getLevel() == Level.ERROR
				&& event.getFormattedMessage().equals("Pipeline work for push delivery delivery-malformed-source failed")));
		assertTrue(appender.list.stream().anyMatch(event -> event.getLevel() == Level.WARN
				&& event.getFormattedMessage().equals("Rejected execution plan for push delivery delivery-unsupported-plan"
						+ " of acme/app at " + REVISION.value() + ": source.location file authority must be empty or localhost")));
	}

	@Test
	void stopsRetryingAfterTwoRateLimitedRetries() {
		connect(true);
		source.rateLimited = true;
		var retryClock = mock(Clock.class);
		when(retryClock.instant()).thenReturn(NOW);
		var retrying = new PipelineOrchestrator(identity -> Optional.ofNullable(connections.get(identity)), source,
				ExecutionTestSupport.jobCreation(jobs, clock), progression(jobs, selector, runner, clock),
				checks, worker, retryClock);
		retrying.handle(push("delivery-rate"));
		when(retryClock.instant()).thenReturn(NOW.plusSeconds(60));
		retrying.retryQueued();
		when(retryClock.instant()).thenReturn(NOW.plusSeconds(180));
		retrying.retryQueued();
		when(retryClock.instant()).thenReturn(NOW.plusSeconds(360));
		retrying.retryQueued();
		assertEquals(3, source.reads.get());
	}

	@Test
	void refusesAPushWhenItCannotTakeMoreWorkButNeverFailsAStatusReport() {
		worker.shutdown();

		assertThrows(RejectedExecutionException.class, () -> orchestrator.handle(push("delivery-1")));
		assertDoesNotThrow(() -> orchestrator.jobCompleted(JobId.newId()));
	}

	@Test
	void shutdownWaitsForQueuedWorkWithoutInterruptingDispatch() throws InterruptedException {
		var executor = mock(ExecutorService.class);
		var draining = new PipelineOrchestrator(identity -> Optional.empty(), source,
				ExecutionTestSupport.jobCreation(jobs, clock),
				progression(jobs, selector, runner, clock), checks, executor, clock);

		draining.shutdown();

		verify(executor).shutdown();
		verify(executor).awaitTermination(10, TimeUnit.SECONDS);
		verify(executor, never()).shutdownNow();
	}

	private void succeed(JobId id) {
		assertEquals(JobStatusReportDecision.APPLIED,
				recorder.record(JobStatusReport.running(id, RUNNER, NOW.plusSeconds(1))).decision());
		assertEquals(JobStatusReportDecision.APPLIED, recorder.record(
				JobStatusReport.succeeded(id, RUNNER, NOW.plusSeconds(1), NOW.plusSeconds(2), 0)).decision());
	}

	private Job job(JobId id) {
		return jobs.find(id).orElseThrow();
	}

	private JobId stepJob(String stepName) {
		return jobs.findBySource(SOURCE).stream()
				.filter(reference -> reference.stepName().equals(stepName))
				.findFirst().orElseThrow().jobId();
	}

	private void connect(boolean active) {
		var connection = RepositoryConnection.connect(REPOSITORY, new BranchName("main"),
				new WebhookConfiguration(new SecretReference("ZEROYAML_GITHUB_WEBHOOK_SECRET")), NOW.minusSeconds(60));
		if (active) {
			connection.activate(NOW.minusSeconds(30));
		}
		connections.put(REPOSITORY, connection);
	}

	private static RepositoryPushEvent push(String deliveryId) {
		return new RepositoryPushEvent(REPOSITORY, new BranchName("main"), REVISION, deliveryId, NOW);
	}

	private static final class StubRepositorySource implements RepositorySource {

		final AtomicInteger reads = new AtomicInteger();
		volatile Set<String> paths = Set.of();
		volatile URI location = LOCATION;
		volatile boolean unavailable;
		volatile boolean rateLimited;

		@Override
		public URI location(RepositoryIdentity repository) {
			return location;
		}

		@Override
		public RepositorySnapshot rootSnapshot(RepositoryIdentity repository, CommitSha revision) {
			reads.incrementAndGet();
			if (rateLimited) {
				throw new RepositoryRateLimitedException("rate limited", Duration.ofMinutes(1));
			}
			if (unavailable) {
				throw new RepositorySnapshotUnavailableException("GitHub API answered status 500");
			}
			return new RepositorySnapshot(paths);
		}
	}
}
