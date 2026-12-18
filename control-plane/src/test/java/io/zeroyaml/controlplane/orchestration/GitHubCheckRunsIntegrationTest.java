package io.zeroyaml.controlplane.orchestration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.net.URI;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.jdbc.test.autoconfigure.AutoConfigureTestDatabase;
import org.springframework.boot.jdbc.test.autoconfigure.JdbcTest;
import org.springframework.boot.testcontainers.context.ImportTestcontainers;
import org.springframework.dao.TransientDataAccessResourceException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

import io.zeroyaml.controlplane.PostgresTestContainer;
import io.zeroyaml.controlplane.domain.event.RepositoryPushEvent;
import io.zeroyaml.controlplane.domain.job.ExecutionDefinition;
import io.zeroyaml.controlplane.domain.job.RepositoryReference;
import io.zeroyaml.controlplane.domain.pipeline.Pipeline;
import io.zeroyaml.controlplane.domain.pipeline.PipelineId;
import io.zeroyaml.controlplane.domain.pipeline.PipelineStep;
import io.zeroyaml.controlplane.domain.repository.BranchName;
import io.zeroyaml.controlplane.domain.repository.CommitSha;
import io.zeroyaml.controlplane.domain.repository.RepositoryIdentity;
import io.zeroyaml.controlplane.orchestration.GitHubCheckRuns.PreflightOutcome;

@JdbcTest
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@ImportTestcontainers(PostgresTestContainer.class)
@Transactional(propagation = Propagation.NOT_SUPPORTED)
class GitHubCheckRunsIntegrationTest {

	private static final RepositoryIdentity REPOSITORY = RepositoryIdentity.github("acme", "checks");
	private static final CommitSha REVISION = new CommitSha("a".repeat(64));
	private static final RepositoryReference SOURCE = new RepositoryReference(
			URI.create("https://github.com/acme/checks.git"), REVISION.value());
	private static final Pipeline PLAN = new Pipeline(new PipelineId(UUID.fromString("d5fa66e0-0635-4e85-9fef-a86cf14b03d8")),
			SOURCE, List.of(new PipelineStep("build", new ExecutionDefinition(List.of("mvn", "package"), "."))));
	private static final RepositoryPushEvent PUSH = push("delivery-1");
	private static final long REMOTE_ID = 415L;
	private static final String DETAILS = "https://ci.example.test";

	@Autowired private JdbcClient jdbc;
	@Autowired private TransactionTemplate transactions;
	private final CheckPublisher client = mock(CheckPublisher.class);
	private final PipelineRunLifecycle lifecycle = mock(PipelineRunLifecycle.class);
	private final Clock clock = mock(Clock.class);
	private GitHubCheckRuns checks;

	@BeforeEach
	void reset() {
		jdbc.sql("DELETE FROM github_check_run").update();
		jdbc.sql("DELETE FROM job").update();
		jdbc.sql("DELETE FROM pipeline_run").update();
		var store = new PipelineRunStore(jdbc, transactions);
		when(lifecycle.summary(anyLong())).thenAnswer(call -> store.summary(call.getArgument(0), Instant.now()));
		when(clock.instant()).thenReturn(Instant.EPOCH);
		when(client.enabled()).thenReturn(true);
		when(client.findOrCreate(eq(REPOSITORY), eq(REVISION.value()), any(UUID.class), anyString())).thenReturn(REMOTE_ID);
		when(client.detailsUrl(anyString())).thenAnswer(call -> DETAILS + call.getArgument(0));
		checks = new GitHubCheckRuns(jdbc, lifecycle, client, clock);
	}

	@ParameterizedTest
	@CsvSource({"SUCCEEDED, success", "CANCELLED, cancelled", "FAILED, failure"})
	void publishesPendingRunningAndTerminalOnTheSameCheck(String status, String conclusion) {
		var check = checks.record(PUSH);
		checks.link(check, PLAN);
		checks.publishBatch();
		var run = insertRun();
		jdbc.sql("UPDATE pipeline_run SET status = 'RUNNING' WHERE id = :id").param("id", run).update();

		// A restarted publisher reads the same committed mapping, even when the trigger is redelivered.
		checks = new GitHubCheckRuns(jdbc, lifecycle, client, clock);
		assertEquals(check, checks.record(PUSH));
		checks.link(check, PLAN);
		checks.publishBatch();
		var job = status.equals("FAILED") ? insertFailure(run) : null;
		jdbc.sql("""
				UPDATE pipeline_run SET status = :status, completed_at = CURRENT_TIMESTAMP, failure_code = :code
				WHERE id = :id
				""").param("status", status).param("code", job == null ? "" : "NON_ZERO_EXIT").param("id", run).update();
		checks.publishBatch();
		assertEquals(check, checks.record(PUSH));
		checks.publishBatch();

		verify(client, times(1)).findOrCreate(eq(REPOSITORY), eq(REVISION.value()), eq(check), anyString());
		var updates = updates(2);
		assertEquals("in_progress", updates.getFirst().get("status"));
		var terminal = updates.getLast();
		assertEquals("completed", terminal.get("status"));
		assertEquals(conclusion, terminal.get("conclusion"));
		assertEquals(DETAILS + "/api/v1/pipeline-runs/" + run, terminal.get("details_url"));
		if (job != null) {
			var summary = (String) ((Map<?, ?>) terminal.get("output")).get("summary");
			assertTrue(summary.contains("Job `build` (`NON_ZERO_EXIT`), exit code 17"));
			assertTrue(summary.contains(DETAILS + "/api/v1/jobs/" + job + "/logs"));
			assertFalse(summary.contains("runner output"));
		}
	}

	@ParameterizedTest
	@CsvSource({"UNSUPPORTED, skipped, no supported build file", "AMBIGUOUS, failure, conflicting build files"})
	void publishesTheReasonNoPipelineRanAndKeepsDistinctDeliveriesSeparate(PreflightOutcome outcome, String conclusion,
			String reason) {
		var skipped = checks.record(PUSH);
		assertEquals(skipped, checks.record(PUSH));
		assertNotEquals(skipped, checks.record(push("delivery-2")));
		checks.finishPreflight(skipped, outcome);

		checks.publishBatch();

		var update = updates(1).getFirst();
		assertEquals(conclusion, update.get("conclusion"));
		assertTrue(((Map<?, ?>) update.get("output")).get("summary").toString().contains(reason));
	}

	@Test
	void updatesTheSameCompletedCheckAfterARecoverableInspectionFailure() {
		var check = checks.record(PUSH);
		checks.finishPreflight(check, PreflightOutcome.INSPECTION_FAILED);
		checks.publishBatch();

		assertEquals(check, checks.record(PUSH));
		checks.link(check, PLAN);
		var run = insertRun();
		checks.publishBatch();
		jdbc.sql("UPDATE pipeline_run SET status = 'SUCCEEDED', completed_at = CURRENT_TIMESTAMP WHERE id = :id")
				.param("id", run).update();
		checks.publishBatch();

		verify(client, times(1)).findOrCreate(eq(REPOSITORY), eq(REVISION.value()), eq(check), anyString());
		var updates = updates(3);
		assertEquals(Arrays.asList("failure", null, "success"), updates.stream().map(update -> update.get("conclusion")).toList());
		assertEquals("queued", updates.get(1).get("status"));
		assertEquals(DETAILS + "/api/v1/pipeline-runs/" + run, updates.get(1).get("details_url"));
	}

	@Test
	void linksAPendingRunFromAnAlreadyQueuedCheck() {
		checks.link(checks.record(PUSH), PLAN);
		checks.publishBatch();
		var run = insertRun();

		checks.publishBatch();
		checks.publishBatch();

		var update = updates(1).getFirst();
		assertEquals("queued", update.get("status"));
		assertEquals(DETAILS + "/api/v1/pipeline-runs/" + run, update.get("details_url"));
	}

	@Test
	void retriesALostCheckRecordBeforeItsPlanLink() {
		var unstable = mock(JdbcClient.class);
		var lost = new TransientDataAccessResourceException("connection lost");
		when(unstable.sql(anyString())).thenThrow(lost, lost).thenAnswer(call -> jdbc.sql(call.getArgument(0)));
		checks = new GitHubCheckRuns(unstable, lifecycle, client, clock);

		checks.link(checks.record(PUSH), PLAN);
		var run = insertRun();
		jdbc.sql("UPDATE pipeline_run SET status = 'SUCCEEDED', completed_at = CURRENT_TIMESTAMP WHERE id = :id")
				.param("id", run).update();
		checks.publishBatch();

		assertEquals("success", updates(1).getFirst().get("conclusion"));
	}

	@Test
	void retriesALostPlanLinkSoTheRunResultStillReachesTheCheck() {
		var check = checks.record(PUSH);
		var unstable = mock(JdbcClient.class);
		when(unstable.sql(anyString())).thenThrow(new TransientDataAccessResourceException("connection lost"))
				.thenAnswer(call -> jdbc.sql(call.getArgument(0)));
		checks = new GitHubCheckRuns(unstable, lifecycle, client, clock);

		checks.link(check, PLAN);
		var run = insertRun();
		jdbc.sql("UPDATE pipeline_run SET status = 'SUCCEEDED', completed_at = CURRENT_TIMESTAMP WHERE id = :id")
				.param("id", run).update();
		checks.publishBatch();

		assertEquals("success", updates(1).getFirst().get("conclusion"));
	}

	@Test
	void retriesALostFinalOutcomeAfterTheEarlierPlanLink() {
		var check = checks.record(PUSH);
		var unstable = mock(JdbcClient.class);
		var lost = new TransientDataAccessResourceException("connection lost");
		when(unstable.sql(anyString())).thenThrow(lost, lost).thenAnswer(call -> jdbc.sql(call.getArgument(0)));
		checks = new GitHubCheckRuns(unstable, lifecycle, client, clock);

		checks.link(check, PLAN);
		checks.finishPreflight(check, PreflightOutcome.INTERNAL_ERROR);
		checks.publishBatch();

		var update = updates(1).getFirst();
		assertEquals("failure", update.get("conclusion"));
		assertTrue(((Map<?, ?>) update.get("output")).get("summary").toString().contains("internal error"));
	}

	@Test
	void failsACheckWhosePushWorkWasLostButWaitsForAScheduledRetry() {
		var lost = checks.record(PUSH);
		var waiting = checks.record(push("delivery-2"));
		checks.awaitRetry(waiting, Duration.ofHours(1));
		var linked = checks.record(push("delivery-3"));
		checks.link(linked, PLAN);
		insertRun();
		checks.publishBatch();

		// Simulates a restart 30 minutes later: past the lost check's grace, inside the retry's.
		jdbc.sql("UPDATE github_check_run SET decide_by = decide_by - INTERVAL '30 minutes'").update();
		checks.publishBatch();

		var update = updates(2).getLast();
		assertEquals("failure", update.get("conclusion"));
		assertTrue(((Map<?, ?>) update.get("output")).get("summary").toString().contains("Redeliver the push"));
		assertEquals(Arrays.asList("INTERNAL_ERROR", "-", "-"), Stream.of(lost, waiting, linked)
				.map(id -> jdbc.sql("SELECT COALESCE(preflight_outcome, '-') FROM github_check_run WHERE id = :id")
						.param("id", id).query(String.class).single())
				.toList());
	}

	@Test
	void pausesEveryCheckAfterARateLimitWithoutSpendingTheRetryBudget() {
		checks.record(PUSH);
		checks.record(push("delivery-2"));
		when(client.findOrCreate(eq(REPOSITORY), eq(REVISION.value()), any(UUID.class), anyString()))
				.thenThrow(new CheckPublicationException("rate limited", Duration.ofMinutes(10), true)).thenReturn(REMOTE_ID);

		checks.publishBatch();
		when(clock.instant()).thenReturn(Instant.EPOCH.plusSeconds(599));
		checks.publishBatch();

		verify(client, times(1)).findOrCreate(eq(REPOSITORY), eq(REVISION.value()), any(UUID.class), anyString());
		assertEquals(0, jdbc.sql("SELECT SUM(publication_failures) FROM github_check_run").query(Integer.class).single());
		assertEquals(1, jdbc.sql("""
				SELECT COUNT(*) FROM github_check_run
				WHERE next_attempt_at > CURRENT_TIMESTAMP + INTERVAL '9 minutes'
				""").query(Integer.class).single());

		jdbc.sql("UPDATE github_check_run SET next_attempt_at = CURRENT_TIMESTAMP").update();
		when(clock.instant()).thenReturn(Instant.EPOCH.plusSeconds(600));
		checks.publishBatch();
		verify(client, times(3)).findOrCreate(eq(REPOSITORY), eq(REVISION.value()), any(UUID.class), anyString());
	}

	@Test
	void serializesConcurrentPublicationWhileThePushCanRecordItsPlan() throws Exception {
		var check = checks.record(PUSH);
		var entered = new CountDownLatch(1);
		var release = new CountDownLatch(1);
		when(client.findOrCreate(eq(REPOSITORY), eq(REVISION.value()), eq(check), anyString())).thenAnswer(call -> {
			assertFalse(TransactionSynchronizationManager.isActualTransactionActive());
			entered.countDown();
			assertTrue(release.await(5, TimeUnit.SECONDS));
			return REMOTE_ID;
		});

		try (var executor = Executors.newSingleThreadExecutor()) {
			var publication = executor.submit(checks::publishBatch);
			try {
				assertTrue(entered.await(5, TimeUnit.SECONDS));
				new GitHubCheckRuns(jdbc, lifecycle, client, clock).publishBatch();
				checks.link(check, PLAN);
				assertEquals(PLAN.id().value(), jdbc.sql("SELECT pipeline_id FROM github_check_run WHERE id = :id")
						.param("id", check).query(UUID.class).single());
			} finally {
				release.countDown();
			}
			publication.get(5, TimeUnit.SECONDS);
		}
		verify(client, times(1)).findOrCreate(eq(REPOSITORY), eq(REVISION.value()), eq(check), anyString());
	}

	@Test
	void stopsAfterTheRetryBudgetAndResumesWhenTheDeliveryIsRepeated() {
		var check = checks.record(PUSH);
		jdbc.sql("UPDATE github_check_run SET publication_failures = 7 WHERE id = :id").param("id", check).update();
		var failure = new CheckPublicationException("unavailable");
		when(client.findOrCreate(eq(REPOSITORY), eq(REVISION.value()), eq(check), anyString()))
				.thenThrow(failure).thenReturn(REMOTE_ID);

		checks.publishBatch();
		jdbc.sql("UPDATE github_check_run SET next_attempt_at = CURRENT_TIMESTAMP WHERE id = :id").param("id", check).update();
		checks.publishBatch();
		verify(client, times(1)).findOrCreate(eq(REPOSITORY), eq(REVISION.value()), eq(check), anyString());

		assertEquals(check, checks.record(PUSH));
		checks.publishBatch();
		verify(client, times(2)).findOrCreate(eq(REPOSITORY), eq(REVISION.value()), eq(check), anyString());
	}

	private long insertRun() {
		return jdbc.sql("""
				INSERT INTO pipeline_run (pipeline_id, repository_location, revision, created_at, trigger_type)
				VALUES (:pipeline, :location, :revision, CURRENT_TIMESTAMP, 'GITHUB_PUSH')
				RETURNING id
				""").param("pipeline", PLAN.id().value()).param("location", SOURCE.location().toString())
				.param("revision", REVISION.value()).query(Long.class).single();
	}

	private UUID insertFailure(long run) {
		var job = UUID.randomUUID();
		jdbc.sql("""
				INSERT INTO job (id, pipeline_run_id, step_name, step_position, step_dependencies, repository_location, revision,
				                 command_json, working_directory, status, created_at, queued_at, started_at, completed_at,
				                 runner_id, runner_instance_id, failure_code, failure_message, exit_code)
				VALUES (:id, :run, 'build', 1, '[]', :location, :revision, '["mvn"]', '.', 'FAILED',
				        CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP,
				        'runner', 'instance', 'NON_ZERO_EXIT', 'runner output stays private', 17)
				""").param("id", job).param("run", run).param("location", SOURCE.location().toString())
				.param("revision", REVISION.value()).update();
		return job;
	}

	private static RepositoryPushEvent push(String delivery) {
		return new RepositoryPushEvent(REPOSITORY, new BranchName("main"), REVISION, delivery, Instant.EPOCH);
	}

	private List<Map<String, Object>> updates(int count) {
		ArgumentCaptor<Map<String, Object>> payload = ArgumentCaptor.captor();
		verify(client, times(count)).update(eq(REPOSITORY), eq(REMOTE_ID), payload.capture());
		return payload.getAllValues();
	}
}
