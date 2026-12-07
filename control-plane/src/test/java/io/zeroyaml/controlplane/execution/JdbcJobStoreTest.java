package io.zeroyaml.controlplane.execution;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.URI;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.jdbc.test.autoconfigure.AutoConfigureTestDatabase;
import org.springframework.boot.jdbc.test.autoconfigure.JdbcTest;
import org.springframework.boot.testcontainers.context.ImportTestcontainers;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;

import io.zeroyaml.controlplane.PostgresTestContainer;
import io.zeroyaml.controlplane.domain.job.ExecutionDefinition;
import io.zeroyaml.controlplane.domain.job.InvalidJobTransitionException;
import io.zeroyaml.controlplane.domain.job.Job;
import io.zeroyaml.controlplane.domain.job.JobId;
import io.zeroyaml.controlplane.domain.job.JobStatus;
import io.zeroyaml.controlplane.domain.job.RepositoryReference;
import io.zeroyaml.controlplane.domain.job.RunnerAssignment;
import io.zeroyaml.controlplane.domain.pipeline.Pipeline;
import io.zeroyaml.controlplane.domain.pipeline.PipelineId;
import io.zeroyaml.controlplane.domain.pipeline.PipelineJob;
import io.zeroyaml.controlplane.domain.pipeline.PipelineJobTranslator;
import io.zeroyaml.controlplane.domain.pipeline.PipelineStep;
import io.zeroyaml.controlplane.events.JobLifecycleEventPublisher;
import tools.jackson.databind.json.JsonMapper;

/** Exercises committed records and row locking against the real migration. */
@JdbcTest
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@ImportTestcontainers(PostgresTestContainer.class)
@Import({JdbcJobStore.class, JdbcJobStoreTest.JsonConfiguration.class})
@Transactional(propagation = Propagation.NOT_SUPPORTED)
class JdbcJobStoreTest {

	private static final Instant NOW = Instant.parse("2026-10-26T10:00:00.123456Z");
	private static final RepositoryReference SOURCE = new RepositoryReference(
			URI.create("https://example.test/acme/project.git"), "abc123");
	private static final PipelineId PIPELINE_ID = new PipelineId(UUID.fromString("d40205cb-fef4-4e35-b012-a785d0f3536f"));
	private static final RunnerAssignment RUNNER = new RunnerAssignment("runner-1", "instance-1");

	@Autowired private JdbcJobStore store;
	@Autowired private JdbcClient jdbc;
	@Autowired private TransactionTemplate transactions;
	@Autowired private JsonMapper json;

	@BeforeEach
	void clearRecords() {
		jdbc.sql("DELETE FROM job").update();
		jdbc.sql("DELETE FROM pipeline_run").update();
	}

	@Test
	void recordsPipelineJobsAndFindsThemByPipelineRepositoryRevisionAndIdentity() {
		var pipeline = pipeline(SOURCE);
		var creation = new PipelineJobCreationService(store, event -> { }, Clock.fixed(NOW, ZoneOffset.UTC)).createJobs(pipeline);
		var build = creation.jobs().get(0);
		var test = creation.jobs().get(1);

		assertEquals(2, creation.createdCount());
		assertEquals(List.of(build, test), store.findByPipeline(PIPELINE_ID, SOURCE));
		assertEquals(List.of(build, test), store.findByRepository(SOURCE.location()));
		assertEquals(List.of(build, test), store.findBySource(SOURCE));
		assertEquals(build, store.findPipelineJob(build.jobId()).orElseThrow());
		assertEquals(List.of(new JobStore.PipelineStepStatus(build, JobStatus.CREATED, List.of(), false),
				new JobStore.PipelineStepStatus(test, JobStatus.CREATED, List.of(), false)),
				store.findPipelineStepStatuses(PIPELINE_ID, SOURCE));
		assertEquals(SOURCE, store.find(build.jobId()).orElseThrow().repository());
		assertEquals(List.of("mvn", "package"), store.find(build.jobId()).orElseThrow().execution().command());
		assertEquals(1, jdbc.sql("SELECT count(*) FROM pipeline_run").query(Integer.class).single());

		var retried = new PipelineJobCreationService(store, event -> { }, Clock.fixed(NOW.plusSeconds(1), ZoneOffset.UTC))
				.createJobs(pipeline);
		assertEquals(0, retried.createdCount());
		assertEquals(2, jdbc.sql("SELECT count(*) FROM job").query(Integer.class).single());
		assertEquals(NOW, store.find(test.jobId()).orElseThrow().createdAt());
	}

	@Test
	void findsOnlyQueuedUnassignedPipelineJobsForRetry() {
		var creation = new PipelineJobCreationService(store, event -> { }, Clock.fixed(NOW, ZoneOffset.UTC))
				.createJobs(pipeline(SOURCE));
		var pending = creation.jobs().getFirst().jobId();
		var assigned = creation.jobs().get(1).jobId();
		store.update(pending, job -> { job.queue(NOW); return job.status(); });
		store.update(assigned, job -> { job.queue(NOW); job.assign(RUNNER); return job.status(); });
		assertEquals(List.of(pending), freshStore().findQueuedUnassignedAfter(null));
		assertTrue(freshStore().findQueuedUnassignedAfter(pending).isEmpty());
	}

	@Test
	void runningSuccessAndFailureSurviveANewStoreInstance() {
		var creation = new PipelineJobCreationService(store, event -> { }, Clock.fixed(NOW, ZoneOffset.UTC))
				.createJobs(pipeline(SOURCE));
		var success = creation.jobs().get(0).jobId();
		var failure = creation.jobs().get(1).jobId();
		for (var id : List.of(success, failure)) {
			store.update(id, job -> { job.queue(NOW.plusSeconds(1)); job.assign(RUNNER); return job.status(); });
		}
		var recorder = new JobExecutionStatusRecorder(store, event -> { });
		for (var id : List.of(success, failure)) {
			assertEquals(JobStatusReportDecision.APPLIED,
					recorder.record(JobStatusReport.running(id, RUNNER, NOW.plusSeconds(2))).decision());
		}
		assertEquals(JobStatus.RUNNING, freshStore().find(success).orElseThrow().status());

		assertEquals(JobStatusReportDecision.APPLIED, recorder.record(JobStatusReport.succeeded(
				success, RUNNER, NOW.plusSeconds(2), NOW.plusSeconds(3), 0)).decision());
		assertEquals(JobStatusReportDecision.APPLIED, recorder.record(JobStatusReport.failed(
				failure, RUNNER, NOW.plusSeconds(2), NOW.plusSeconds(4), 7,
				JobExecutionFailureReason.NON_ZERO_EXIT, "Command exited with status 7")).decision());
		var restarted = freshStore();
		var succeeded = restarted.find(success).orElseThrow();
		var failed = restarted.find(failure).orElseThrow();
		assertEquals(JobStatus.SUCCEEDED, succeeded.status());
		assertEquals(0, succeeded.exit().orElseThrow());
		assertEquals(JobStatus.FAILED, failed.status());
		assertEquals(NOW.plusSeconds(1), failed.queuedAt().orElseThrow());
		assertEquals(NOW.plusSeconds(2), failed.startedAt().orElseThrow());
		assertEquals(NOW.plusSeconds(4), failed.completedAt().orElseThrow());
		assertEquals(RUNNER, failed.runnerAssignment().orElseThrow());
		assertEquals("NON_ZERO_EXIT", failed.failure().orElseThrow().code());
		assertEquals("Command exited with status 7", failed.failure().orElseThrow().message());
		assertEquals(7, failed.failure().orElseThrow().exitCode());
	}

	@Test
	void dispatchAssignmentOfAQueuedOrCancelledJobSurvivesANewStoreInstance() {
		var creation = new PipelineJobCreationService(store, event -> { }, Clock.fixed(NOW, ZoneOffset.UTC))
				.createJobs(pipeline(SOURCE));
		var queued = creation.jobs().get(0).jobId();
		var cancelled = creation.jobs().get(1).jobId();
		for (var id : List.of(queued, cancelled)) {
			store.update(id, job -> { job.queue(NOW.plusSeconds(1)); job.assign(RUNNER); return job.status(); });
		}
		store.update(cancelled, job -> { job.cancel(NOW.plusSeconds(2)); return job.status(); });

		var restoredQueued = freshStore().find(queued).orElseThrow();
		var restoredCancelled = freshStore().find(cancelled).orElseThrow();

		assertEquals(JobStatus.QUEUED, restoredQueued.status());
		assertEquals(RUNNER, restoredQueued.runnerAssignment().orElseThrow());
		assertTrue(restoredQueued.startedAt().isEmpty());
		assertEquals(JobStatus.CANCELLED, restoredCancelled.status());
		assertEquals(RUNNER, restoredCancelled.runnerAssignment().orElseThrow());
		assertThrows(DataIntegrityViolationException.class, () -> jdbc.sql(
				"UPDATE job SET runner_id = 'runner-2', runner_instance_id = NULL WHERE id = :id")
				.param("id", queued.value()).update());
	}

	@Test
	void rejectsInvalidTransitionWithoutChangingCommittedState() {
		var id = new PipelineJobCreationService(store, event -> { }, Clock.fixed(NOW, ZoneOffset.UTC))
				.createJobs(pipeline(SOURCE)).jobs().get(0).jobId();
		assertThrows(InvalidJobTransitionException.class,
				() -> store.update(id, job -> { job.succeed(NOW.plusSeconds(1)); return job; }));
		assertEquals(JobStatus.CREATED, freshStore().find(id).orElseThrow().status());
		assertThrows(IllegalStateException.class, () -> store.update(id, job -> {
			job.queue(NOW.plusSeconds(1));
			throw new IllegalStateException("change failed after mutation");
		}));
		assertEquals(JobStatus.CREATED, freshStore().find(id).orElseThrow().status());

		store.update(id, job -> { job.queue(NOW.plusSeconds(1)); return job.status(); });
		assertThrows(IllegalArgumentException.class, () -> store.update(id, job -> {
			job.start(RUNNER, NOW.minusSeconds(1));
			return job;
		}));
		assertEquals(JobStatus.QUEUED, freshStore().find(id).orElseThrow().status());
	}

	@Test
	void unknownJobAndUnsafeRepositoryLocationAreRefused() {
		assertTrue(store.find(JobId.newId()).isEmpty());
		assertTrue(store.update(JobId.newId(), job -> { throw new AssertionError("callback ran"); }).isEmpty());
		var unsafe = new RepositoryReference(URI.create("https://token@example.test/project.git"), "abc123");
		assertThrows(IllegalArgumentException.class, () -> store.recordIfAbsent(Job.create(
				unsafe, new ExecutionDefinition(List.of("mvn", "test"), "."), NOW)));
		assertEquals(0, jdbc.sql("SELECT count(*) FROM job").query(Integer.class).single());
	}

	@Test
	void directJobsAlsoPersistAndCanBeLinkedAfterPartialCreation() {
		var pipeline = pipeline(SOURCE);
		var translated = new io.zeroyaml.controlplane.domain.pipeline.PipelineJobTranslator().translate(pipeline, NOW);
		var direct = translated.get(0).job();
		assertSame(direct, store.recordIfAbsent(direct));
		var creation = new PipelineJobCreationService(store, event -> { }, Clock.fixed(NOW, ZoneOffset.UTC)).createJobs(pipeline);
		assertEquals(1, creation.createdCount());
		assertEquals(creation.jobs(), freshStore().findByPipeline(PIPELINE_ID, SOURCE));
	}

	@Test
	void reorderedPlanKeepsJobsAndUpdatesTheirStepOrder() {
		var pipeline = pipeline(SOURCE);
		var service = new PipelineJobCreationService(store, event -> { }, Clock.fixed(NOW, ZoneOffset.UTC));
		var first = service.createJobs(pipeline);
		var buildId = first.jobs().get(0).jobId();
		store.update(buildId, job -> { job.queue(NOW.plusSeconds(1)); return job.status(); });

		var reordered = new Pipeline(PIPELINE_ID, SOURCE, List.of(
				pipeline.steps().get(1), pipeline.steps().get(0)));
		var second = service.createJobs(reordered);

		assertEquals(0, second.createdCount());
		assertEquals(List.of("test", "build"), second.jobs().stream().map(PipelineJobReference::stepName).toList());
		assertEquals(second.jobs(), freshStore().findByPipeline(PIPELINE_ID, SOURCE));
		assertEquals(JobStatus.QUEUED, freshStore().find(buildId).orElseThrow().status());
		assertEquals(2, jdbc.sql("SELECT count(*) FROM job").query(Integer.class).single());
	}

	@Test
	void stepDependenciesSurviveANewStoreInstanceAndCannotBeRewritten() {
		var build = new PipelineStep("build", new ExecutionDefinition(List.of("mvn", "package"), "."));
		var test = new PipelineStep("test", new ExecutionDefinition(List.of("mvn", "test"), "."), List.of("build"));
		var service = new PipelineJobCreationService(store, event -> { }, Clock.fixed(NOW, ZoneOffset.UTC));
		var first = service.createJobs(new Pipeline(PIPELINE_ID, SOURCE, List.of(build, test)));

		assertEquals(List.of(List.of(), List.of("build")), dependencies(freshStore()));

		var recordedTest = first.jobs().get(1);
		var sameIdentity = Job.create(recordedTest.jobId(), SOURCE, test.execution(), NOW);
		assertThrows(IllegalStateException.class, () -> store.recordIfAbsent(
				new PipelineJob(PIPELINE_ID, 2, "test", sameIdentity, List.of())));
		assertEquals(List.of(List.of(), List.of("build")), dependencies(freshStore()));
	}

	@Test
	void dependenciesNameTheJobsOfThePlanThatRecordedThem() {
		var build = new PipelineStep("build", new ExecutionDefinition(List.of("mvn", "package"), "."));
		var test = new PipelineStep("test", new ExecutionDefinition(List.of("mvn", "test"), "."), List.of("build"));
		var service = new PipelineJobCreationService(store, event -> { }, Clock.fixed(NOW, ZoneOffset.UTC));
		var first = service.createJobs(new Pipeline(PIPELINE_ID, SOURCE, List.of(build, test))).jobs();

		var replacement = new PipelineStep("build", new ExecutionDefinition(List.of("mvn", "install"), "."));
		var revised = service.createJobs(new Pipeline(PIPELINE_ID, SOURCE, List.of(replacement, test))).jobs();

		var statuses = freshStore().findPipelineStepStatuses(PIPELINE_ID, SOURCE);
		var testStatus = statuses.stream().filter(status -> status.reference().jobId().equals(first.get(1).jobId()))
				.findFirst().orElseThrow();
		assertEquals(4, statuses.size());
		assertNotEquals(first.get(1).jobId(), revised.get(1).jobId());
		assertEquals(List.of(first.get(0).jobId()), testStatus.dependsOn());
		var revisedTestStatus = statuses.stream().filter(status -> status.reference().jobId().equals(revised.get(1).jobId()))
				.findFirst().orElseThrow();
		assertEquals(List.of(revised.get(0).jobId()), revisedTestStatus.dependsOn());
	}

	@Test
	void redeliveryReusesMigratedJobIdsWhenTheirPrerequisitesMatch() {
		var build = new PipelineStep("build", new ExecutionDefinition(List.of("mvn", "package"), "."));
		var test = new PipelineStep("test", new ExecutionDefinition(List.of("mvn", "test"), "."));
		var legacyJobs = new PipelineJobTranslator().translate(new Pipeline(PIPELINE_ID, SOURCE, List.of(build, test)), NOW);
		store.recordIfAbsent(legacyJobs.getFirst());
		var buildId = legacyJobs.getFirst().job().id();
		var testJob = legacyJobs.getLast().job();
		// V4 backfills the legacy test Job with its strict-order predecessor.
		store.recordIfAbsent(new PipelineJob(PIPELINE_ID, 2, "test", testJob, List.of(buildId)));

		var service = new PipelineJobCreationService(freshStore(), event -> { }, Clock.fixed(NOW, ZoneOffset.UTC));
		var replay = service.createJobs(new Pipeline(PIPELINE_ID, SOURCE,
				List.of(build, new PipelineStep("test", test.execution(), List.of("build")))));

		assertEquals(0, replay.createdCount());
		assertEquals(List.of(buildId, testJob.id()), replay.jobs().stream().map(PipelineJobReference::jobId).toList());
	}

	@Test
	void stepStatusesReportWhetherAJobIsAssignedToARunner() {
		var creation = new PipelineJobCreationService(store, event -> { }, Clock.fixed(NOW, ZoneOffset.UTC))
				.createJobs(pipeline(SOURCE));
		var assigned = creation.jobs().get(0).jobId();
		var unassigned = creation.jobs().get(1).jobId();
		store.update(assigned, job -> { job.queue(NOW.plusSeconds(1)); job.assign(RUNNER); return job.status(); });
		store.update(unassigned, job -> { job.queue(NOW.plusSeconds(1)); return job.status(); });

		var statuses = freshStore().findPipelineStepStatuses(PIPELINE_ID, SOURCE);

		assertEquals(List.of(JobStatus.QUEUED, JobStatus.QUEUED),
				statuses.stream().map(JobStore.PipelineStepStatus::status).toList());
		assertEquals(List.of(true, false), statuses.stream().map(JobStore.PipelineStepStatus::runnerAssigned).toList());
	}

	@Test
	void aJobRecordedOutsideAPipelineGetsItsDependenciesWhenItIsLinked() {
		var test = new PipelineStep("test", new ExecutionDefinition(List.of("mvn", "test"), "."), List.of("build"));
		var pipeline = new Pipeline(PIPELINE_ID, SOURCE, List.of(
				new PipelineStep("build", new ExecutionDefinition(List.of("mvn", "package"), ".")), test));
		var translated = new PipelineJobTranslator().translate(pipeline, NOW);
		store.recordIfAbsent(translated.get(1).job());
		assertTrue(jdbc.sql("SELECT step_dependencies IS NULL FROM job").query(Boolean.class).single());

		new PipelineJobCreationService(store, event -> { }, Clock.fixed(NOW, ZoneOffset.UTC)).createJobs(pipeline);

		assertEquals(List.of(List.of(), List.of("build")), dependencies(freshStore()));
	}

	@Test
	void aSkippedJobSurvivesANewStoreInstance() {
		var id = new PipelineJobCreationService(store, event -> { }, Clock.fixed(NOW, ZoneOffset.UTC))
				.createJobs(pipeline(SOURCE)).jobs().get(1).jobId();

		store.update(id, job -> { job.skip(NOW.plusSeconds(5)); return job.status(); });

		var restored = freshStore().find(id).orElseThrow();
		assertEquals(JobStatus.SKIPPED, restored.status());
		assertEquals(NOW.plusSeconds(5), restored.completedAt().orElseThrow());
		assertTrue(restored.queuedAt().isEmpty());
		assertTrue(restored.startedAt().isEmpty());
		assertTrue(restored.runnerAssignment().isEmpty());
		assertTrue(restored.failure().isEmpty());
		assertEquals(JobStatus.SKIPPED, freshStore().findPipelineStepStatuses(PIPELINE_ID, SOURCE).get(1).status());
	}

	@Test
	void theSchemaRefusesInconsistentSkippedJobsAndDependencyLists() {
		var creation = new PipelineJobCreationService(store, event -> { }, Clock.fixed(NOW, ZoneOffset.UTC))
				.createJobs(pipeline(SOURCE));
		var skipped = creation.jobs().get(0).jobId();
		var other = creation.jobs().get(1).jobId();
		store.update(skipped, job -> { job.skip(NOW.plusSeconds(1)); return job.status(); });

		assertRefused("UPDATE job SET queued_at = completed_at WHERE id = :id", skipped);
		assertRefused("UPDATE job SET runner_id = 'runner-1', runner_instance_id = 'instance-1' WHERE id = :id", skipped);
		assertRefused("UPDATE job SET completed_at = NULL WHERE id = :id", skipped);
		assertRefused("UPDATE job SET step_dependencies = NULL WHERE id = :id", other);
		assertRefused("UPDATE job SET step_dependencies = '{\"build\": true}'::jsonb WHERE id = :id", other);
		assertRefused("UPDATE job SET status = 'PAUSED' WHERE id = :id", other);
	}

	@Test
	void pipelineLookupSeparatesSourcesSharingAnIdentity() {
		var service = new PipelineJobCreationService(store, event -> { }, Clock.fixed(NOW, ZoneOffset.UTC));
		var original = service.createJobs(pipeline(SOURCE));
		var otherRepository = new RepositoryReference(URI.create("https://example.test/acme/other.git"), "abc123");
		var otherRevision = new RepositoryReference(SOURCE.location(), "def456");
		var second = service.createJobs(pipeline(otherRepository));
		var third = service.createJobs(pipeline(otherRevision));

		assertEquals(original.jobs(), store.findByPipeline(PIPELINE_ID, SOURCE));
		assertEquals(second.jobs(), store.findByPipeline(PIPELINE_ID, otherRepository));
		assertEquals(third.jobs(), store.findByPipeline(PIPELINE_ID, otherRevision));
		assertEquals(3, jdbc.sql("SELECT count(*) FROM pipeline_run").query(Integer.class).single());
	}

	@Test
	void logAttributionDoesNotWaitForOrWriteTheLifecycleRow() throws Exception {
		var id = new PipelineJobCreationService(store, event -> { }, Clock.fixed(NOW, ZoneOffset.UTC))
				.createJobs(pipeline(SOURCE)).jobs().getFirst().jobId();
		store.update(id, job -> {
			job.queue(NOW.plusSeconds(1));
			job.start(RUNNER, NOW.plusSeconds(2));
			return job.status();
		});
		var version = jdbc.sql("SELECT xmin::text FROM job WHERE id = :id")
				.param("id", id.value()).query(String.class).single();
		var logs = new InMemoryJobLogStore();
		var recorder = new JobLogRecorder(freshStore(), logs);
		try (var executor = Executors.newSingleThreadExecutor()) {
			transactions.executeWithoutResult(transaction -> {
				jdbc.sql("SELECT id FROM job WHERE id = :id FOR UPDATE")
						.param("id", id.value()).query(UUID.class).single();
				var append = executor.submit(() -> recorder.append(new JobLogRecord(id, RUNNER, 1,
						NOW.minusSeconds(3600), JobLogRecord.Stream.STDOUT, new byte[] { 'x' }, false, false, false)));
				try {
					// This must finish while another connection still owns the lifecycle lock.
					assertTrue(append.get(5, TimeUnit.SECONDS));
				} catch (Exception exception) {
					throw new AssertionError("log attribution waited for a lifecycle row lock", exception);
				}
			});
		}
		assertEquals(1, logs.snapshot(id).size());
		assertEquals(version, jdbc.sql("SELECT xmin::text FROM job WHERE id = :id")
				.param("id", id.value()).query(String.class).single());
		assertEquals(JobStatus.RUNNING, freshStore().find(id).orElseThrow().status());
	}

	@Test
	void concurrentTerminalReportsCommitOneOutcome() throws Exception {
		var id = new PipelineJobCreationService(store, event -> { }, Clock.fixed(NOW, ZoneOffset.UTC))
				.createJobs(pipeline(SOURCE)).jobs().get(0).jobId();
		store.update(id, job -> { job.queue(NOW.plusSeconds(1)); job.assign(RUNNER); return job.status(); });
		var report = JobStatusReport.succeeded(id, RUNNER, NOW.plusSeconds(2), NOW.plusSeconds(3), 0);
		var start = new CyclicBarrier(2);
		var executor = Executors.newFixedThreadPool(2);
		try {
			var first = executor.submit(() -> {
				start.await(10, TimeUnit.SECONDS);
				return new JobExecutionStatusRecorder(store, event -> { }).record(report).decision();
			});
			var second = executor.submit(() -> {
				start.await(10, TimeUnit.SECONDS);
				return new JobExecutionStatusRecorder(freshStore(), event -> { }).record(report).decision();
			});
			assertEquals(List.of(JobStatusReportDecision.APPLIED, JobStatusReportDecision.DUPLICATE),
					List.of(first.get(30, TimeUnit.SECONDS), second.get(30, TimeUnit.SECONDS)).stream().sorted().toList());
			assertEquals(JobStatus.SUCCEEDED, freshStore().find(id).orElseThrow().status());
		} finally {
			executor.shutdownNow();
		}
	}

	@Test
	void lifecycleEventsAreHandedOverOnlyAfterTheirTransitionIsCommitted() {
		// Each event reads its Job on another thread, so through another connection
		// that sees committed rows only. An event handed over inside the transaction
		// would find no Job, or the state before the transition.
		var observed = new ArrayList<String>();
		JobLifecycleEventPublisher events = event -> observed.add(event.type() + ":" + CompletableFuture
				.supplyAsync(() -> freshStore().find(event.jobId()).map(job -> job.status().name()).orElse("MISSING"))
				.join());
		var id = new PipelineJobCreationService(store, events, Clock.fixed(NOW, ZoneOffset.UTC))
				.createJobs(pipeline(SOURCE)).jobs().get(0).jobId();
		store.update(id, job -> { job.queue(NOW.plusSeconds(1)); job.assign(RUNNER); return job.status(); });

		var recorder = new JobExecutionStatusRecorder(store, events);
		recorder.record(JobStatusReport.running(id, RUNNER, NOW.plusSeconds(2)));
		recorder.record(JobStatusReport.succeeded(id, RUNNER, NOW.plusSeconds(2), NOW.plusSeconds(3), 0));

		assertEquals(List.of("ACCEPTED:CREATED", "ACCEPTED:CREATED", "STARTED:RUNNING", "SUCCEEDED:SUCCEEDED"), observed);
	}

	/** Each step's recorded dependencies, as the step names of the Jobs they identify. */
	private List<List<String>> dependencies(JdbcJobStore source) {
		var statuses = source.findPipelineStepStatuses(PIPELINE_ID, SOURCE);
		return statuses.stream().map(status -> status.dependsOn().stream()
				.map(dependency -> statuses.stream().map(JobStore.PipelineStepStatus::reference)
						.filter(reference -> reference.jobId().equals(dependency))
						.findFirst().orElseThrow().stepName())
				.toList()).toList();
	}

	private void assertRefused(String statement, JobId id) {
		assertThrows(DataIntegrityViolationException.class,
				() -> jdbc.sql(statement).param("id", id.value()).update(), statement);
	}

	private JdbcJobStore freshStore() {
		return new JdbcJobStore(jdbc, transactions, json);
	}

	private static Pipeline pipeline(RepositoryReference source) {
		return new Pipeline(PIPELINE_ID, source, List.of(
				new PipelineStep("build", new ExecutionDefinition(List.of("mvn", "package"), ".")),
				new PipelineStep("test", new ExecutionDefinition(List.of("mvn", "test"), "."))));
	}

	@TestConfiguration
	static class JsonConfiguration {
		@Bean JsonMapper jsonMapper() { return JsonMapper.builder().build(); }
	}
}
