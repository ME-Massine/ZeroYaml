package io.zeroyaml.controlplane.execution;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.net.URI;
import java.sql.Types;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

import javax.sql.DataSource;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.jdbc.test.autoconfigure.AutoConfigureTestDatabase;
import org.springframework.boot.jdbc.test.autoconfigure.JdbcTest;
import org.springframework.boot.testcontainers.context.ImportTestcontainers;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import io.zeroyaml.controlplane.PostgresTestContainer;
import io.zeroyaml.controlplane.domain.job.ExecutionDefinition;
import io.zeroyaml.controlplane.domain.job.JobId;
import io.zeroyaml.controlplane.domain.job.RepositoryReference;
import io.zeroyaml.controlplane.domain.pipeline.Pipeline;
import io.zeroyaml.controlplane.domain.pipeline.PipelineId;
import io.zeroyaml.controlplane.domain.pipeline.PipelineJob;
import io.zeroyaml.controlplane.domain.pipeline.PipelineJobTranslator;
import io.zeroyaml.controlplane.domain.pipeline.PipelineStep;

/**
 * Proves that {@code V4__add_step_dependencies_and_skipped_jobs.sql} gives Jobs
 * recorded before it the strict order they were executed in: each Job depends on
 * exactly the Jobs recorded before it in its run, in (step_position, id) order.
 * The migration runs in its own schema, so the shared test database is left
 * untouched.
 */
@JdbcTest
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@ImportTestcontainers(PostgresTestContainer.class)
@Transactional(propagation = Propagation.NOT_SUPPORTED)
class StepDependencyMigrationTest {

	private static final String SCHEMA = "step_dependency_migration";

	@Autowired private DataSource dataSource;
	@Autowired private JdbcClient jdbc;

	@BeforeEach
	void migrateToTheVersionBeforeDependencies() {
		dropSchema();
		flyway("3").migrate();
	}

	@AfterEach
	void dropSchema() {
		jdbc.sql("DROP SCHEMA IF EXISTS " + SCHEMA + " CASCADE").update();
	}

	@Test
	void v6ClosesTerminalHistoryAndLeavesLiveRunsOpen() {
		var completed = insertRun("7c1f8f6e-1a5d-4c55-8f0f-6f1d2f3c4b5a");
		var live = insertRun("9a3b7c2d-4e5f-4a1b-8c9d-0e1f2a3b4c5d");
		var done = insertJob(completed, "done", 1, "00000000-0000-0000-0000-000000000001");
		insertJob(live, "live", 1, "00000000-0000-0000-0000-000000000002");
		flyway("5").migrate();
		jdbc.sql("UPDATE " + SCHEMA + ".job SET status = 'SUCCEEDED', queued_at = created_at, started_at = created_at, "
				+ "completed_at = created_at + interval '1 second', runner_id = 'r', runner_instance_id = 'i' WHERE id = :id")
				.param("id", done).update();
		flyway("6").migrate();
		assertEquals("SUCCEEDED", jdbc.sql("SELECT status FROM " + SCHEMA + ".pipeline_run WHERE id = :id")
				.param("id", completed).query(String.class).single());
		assertEquals(true, jdbc.sql("SELECT completed_at IS NOT NULL FROM " + SCHEMA + ".pipeline_run WHERE id = :id")
				.param("id", completed).query(Boolean.class).single());
		assertEquals("PENDING", jdbc.sql("SELECT status FROM " + SCHEMA + ".pipeline_run WHERE id = :id")
				.param("id", live).query(String.class).single());
	}

	@Test
	void v7KeepsTheTriggerUnknownForAnExistingRun() {
		var run = insertRun("7c1f8f6e-1a5d-4c55-8f0f-6f1d2f3c4b5a");
		flyway("7").migrate();
		assertEquals("UNKNOWN", jdbc.sql("SELECT trigger_type FROM " + SCHEMA + ".pipeline_run WHERE id = :id")
				.param("id", run).query(String.class).single());
	}

	@Test
	void eachRecordedJobDependsOnExactlyTheJobsRecordedBeforeItInItsRun() {
		var run = insertRun("7c1f8f6e-1a5d-4c55-8f0f-6f1d2f3c4b5a");
		var otherRun = insertRun("9a3b7c2d-4e5f-4a1b-8c9d-0e1f2a3b4c5d");
		var build = insertJob(run, "build", 1, "00000000-0000-0000-0000-000000000001");
		// Another plan recorded the same step at the same position. Under V3 it waited for
		// the first build, so it must depend on that Job, even though it shares the name.
		var replannedBuild = insertJob(run, "build", 1, "00000000-0000-0000-0000-000000000002");
		var test = insertJob(run, "test", 2, "00000000-0000-0000-0000-000000000003");
		var replannedTest = insertJob(run, "test", 2, "00000000-0000-0000-0000-000000000004");
		var packaging = insertJob(run, "package", 3, "00000000-0000-0000-0000-000000000005");
		var alone = insertJob(otherRun, "build", 1, "00000000-0000-0000-0000-000000000006");
		var direct = insertJob(null, null, null, "00000000-0000-0000-0000-000000000007");

		flyway("4").migrate();

		assertEquals(jsonArray(), dependencies(build));
		assertEquals(jsonArray(build), dependencies(replannedBuild));
		assertEquals(jsonArray(build, replannedBuild), dependencies(test));
		assertEquals(jsonArray(build, replannedBuild, test), dependencies(replannedTest));
		assertEquals(jsonArray(build, replannedBuild, test, replannedTest), dependencies(packaging));
		assertEquals(jsonArray(), dependencies(alone));
		assertNull(dependencies(direct));
		assertEquals(List.of("CREATED"), jdbc.sql("SELECT DISTINCT status FROM " + SCHEMA + ".job")
				.query(String.class).list());
	}

	@Test
	void twoPlansThatOrderTheSameStepsDifferentlyInOneRunGetNoCircularDependencies() {
		var run = insertRun("7c1f8f6e-1a5d-4c55-8f0f-6f1d2f3c4b5a");
		// Plan 1 is build, test; plan 2 is test, build. A backfill by step name would make
		// build and test depend on each other.
		var firstBuild = insertJob(run, "build", 1, "00000000-0000-0000-0000-000000000001");
		var firstTest = insertJob(run, "test", 2, "00000000-0000-0000-0000-000000000002");
		var secondTest = insertJob(run, "test", 1, "00000000-0000-0000-0000-000000000003");
		var secondBuild = insertJob(run, "build", 2, "00000000-0000-0000-0000-000000000004");

		flyway("4").migrate();

		// V3 order is (step_position, id); each Job depends only on Jobs before it.
		assertEquals(jsonArray(), dependencies(firstBuild));
		assertEquals(jsonArray(firstBuild), dependencies(secondTest));
		assertEquals(jsonArray(firstBuild, secondTest), dependencies(firstTest));
		assertEquals(jsonArray(firstBuild, secondTest, firstTest), dependencies(secondBuild));
	}

	@Test
	void reusesLegacyIdentitiesAfterBackfillEvenWithAnotherPlanInTheRun() {
		var pipelineId = new PipelineId(UUID.fromString("7c1f8f6e-1a5d-4c55-8f0f-6f1d2f3c4b5a"));
		var source = new RepositoryReference(URI.create("https://example.test/acme/app.git"), "abc123");
		var build = new PipelineStep("build", new ExecutionDefinition(List.of("make"), "."));
		var test = new PipelineStep("test", new ExecutionDefinition(List.of("make", "test"), "."), List.of("build"));
		var parallelTest = new PipelineStep("test", test.execution());
		var translator = new PipelineJobTranslator();
		var now = Instant.parse("2026-01-01T10:00:00Z");
		// The V3 identity was independent of declared dependencies.
		var original = translator.translate(new Pipeline(pipelineId, source, List.of(build, parallelTest)), now);
		var buildId = original.get(0).job().id();
		var testId = original.get(1).job().id();
		var alternateBuild = new JobId(UUID.fromString("00000000-0000-0000-0000-000000000001"));
		var run = insertRun(pipelineId.value().toString());
		insertJob(run, "build", 1, buildId.value().toString());
		insertJob(run, "build", 1, alternateBuild.value().toString());
		insertJob(run, "test", 2, testId.value().toString());

		flyway("4").migrate();

		assertEquals(jsonArray(alternateBuild.value(), buildId.value()), dependencies(testId.value()));
		var recorded = Map.of(buildId, List.of(alternateBuild), testId, List.of(alternateBuild, buildId));
		var positions = jdbc.sql("SELECT id, step_position FROM " + SCHEMA + ".job WHERE legacy_step_order")
				.query((row, number) -> Map.entry(new JobId(row.getObject("id", UUID.class)), row.getInt("step_position")))
				.list().stream().filter(entry -> recorded.containsKey(entry.getKey()))
				.collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
		var replay = translator.translate(new Pipeline(pipelineId, source, List.of(build, test)), now, recorded, positions);
		assertEquals(List.of(buildId, testId), replay.stream().map(PipelineJob::job).map(job -> job.id()).toList());
		assertEquals(recorded.get(testId), replay.get(1).dependsOn());

		var changed = translator.translate(new Pipeline(pipelineId, source, List.of(build, parallelTest)), now, recorded, positions);
		assertNotEquals(testId, changed.get(1).job().id());
		assertEquals(List.of(), changed.get(1).dependsOn());
	}

	private Flyway flyway(String target) {
		return Flyway.configure()
				.dataSource(dataSource)
				.schemas(SCHEMA)
				.locations("classpath:db/migration")
				.target(target)
				.load();
	}

	private long insertRun(String pipelineId) {
		return jdbc.sql("INSERT INTO " + SCHEMA + ".pipeline_run (pipeline_id, repository_location, revision, created_at) "
						+ "VALUES (CAST(:pipelineId AS uuid), 'https://example.test/acme/app.git', 'abc123', now()) RETURNING id")
				.param("pipelineId", pipelineId).query(Long.class).single();
	}

	private UUID insertJob(Long runId, String stepName, Integer position, String id) {
		jdbc.sql("INSERT INTO " + SCHEMA + ".job (id, pipeline_run_id, step_name, step_position, repository_location, "
						+ "revision, command_json, working_directory, status, created_at) "
						+ "VALUES (CAST(:id AS uuid), :runId, :stepName, :position, 'https://example.test/acme/app.git', "
						+ "'abc123', '[\"make\"]'::jsonb, '.', 'CREATED', now())")
				.param("id", id)
				.param("runId", runId, Types.BIGINT)
				.param("stepName", stepName, Types.VARCHAR)
				.param("position", position, Types.INTEGER)
				.update();
		return UUID.fromString(id);
	}

	/** The text form PostgreSQL gives a JSONB array of the identities, in the given order. */
	private static String jsonArray(UUID... ids) {
		return Arrays.stream(ids).map(id -> "\"" + id + "\"").collect(Collectors.joining(", ", "[", "]"));
	}

	private String dependencies(UUID id) {
		return jdbc.sql("SELECT step_dependencies::text FROM " + SCHEMA + ".job WHERE id = :id")
				.param("id", id).query((row, number) -> row.getString(1)).list().getFirst();
	}
}
