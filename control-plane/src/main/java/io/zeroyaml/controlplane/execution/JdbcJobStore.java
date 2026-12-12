package io.zeroyaml.controlplane.execution;

import java.net.URI;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.function.Function;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.support.TransactionTemplate;

import io.zeroyaml.controlplane.domain.job.ExecutionDefinition;
import io.zeroyaml.controlplane.domain.job.Job;
import io.zeroyaml.controlplane.domain.job.JobFailure;
import io.zeroyaml.controlplane.domain.job.JobId;
import io.zeroyaml.controlplane.domain.job.JobStatus;
import io.zeroyaml.controlplane.domain.job.RepositoryReference;
import io.zeroyaml.controlplane.domain.job.RunnerAssignment;
import io.zeroyaml.controlplane.domain.pipeline.PipelineId;
import io.zeroyaml.controlplane.domain.pipeline.PipelineJob;
import io.zeroyaml.controlplane.domain.pipeline.PipelineTrigger;
import tools.jackson.databind.json.JsonMapper;

/**
 * PostgreSQL source of truth for Job state and pipeline links. A row lock holds
 * each update through its commit, including domain validation and the callback.
 * Separate Control Plane processes therefore reconcile reports for one Job in
 * the same order without blocking updates to unrelated Jobs.
 */
@Repository
class JdbcJobStore implements JobStore {

	private static final String JOB_COLUMNS = """
			SELECT id, repository_location, revision, command_json, working_directory,
			       status, created_at, queued_at, started_at, completed_at,
			       runner_id, runner_instance_id, failure_code, failure_message, exit_code
			FROM job WHERE id = :id
			""";
	private static final String REFERENCE_COLUMNS = """
			SELECT r.pipeline_id, j.step_position, j.step_name, j.id
			FROM job j JOIN pipeline_run r ON r.id = j.pipeline_run_id
			""";

	private final JdbcClient jdbc;
	private final TransactionTemplate transactions;
	private final JsonMapper json;

	JdbcJobStore(JdbcClient jdbc, TransactionTemplate transactions, JsonMapper json) {
		this.jdbc = Objects.requireNonNull(jdbc, "jdbc must not be null");
		this.transactions = Objects.requireNonNull(transactions, "transactions must not be null");
		this.json = Objects.requireNonNull(json, "json must not be null");
	}

	@Override
	public Job recordIfAbsent(Job job) {
		Objects.requireNonNull(job, "job must not be null");
		return record(job, null, null, null, null);
	}

	@Override
	public void recordPlan(List<PipelineJob> plan, PipelineTrigger trigger, Consumer<PipelineJob> accepted) {
		var created = transactions.execute(transaction -> {
			var recorded = new ArrayList<PipelineJob>();
			// The first step locks the run row through commit. A scanner cannot
			// observe a partial plan or close the run during creation.
			for (var step : plan) {
				if (recordPipelineJob(step, trigger) == step.job()) {
					recorded.add(step);
				}
			}
			return recorded;
		});
		Objects.requireNonNull(created).forEach(accepted);
	}

	@Override
	public Job recordIfAbsent(PipelineJob pipelineJob) {
		return recordPipelineJob(pipelineJob, PipelineTrigger.UNKNOWN);
	}

	private Job recordPipelineJob(PipelineJob pipelineJob, PipelineTrigger trigger) {
		Objects.requireNonNull(pipelineJob, "pipelineJob must not be null");
		var job = pipelineJob.job();
		return Objects.requireNonNull(transactions.execute(transaction -> {
			var source = job.repository();
			validateLocation(source.location());
			jdbc.sql("""
						INSERT INTO pipeline_run (pipeline_id, repository_location, revision, created_at, trigger_type)
						VALUES (:pipelineId, :location, :revision, :createdAt, :trigger)
						ON CONFLICT ON CONSTRAINT pipeline_run_source_key DO NOTHING
						""")
					.param("pipelineId", pipelineJob.pipelineId().value())
					.param("location", source.location().toString())
					.param("revision", source.revision())
					.param("createdAt", toColumn(job.createdAt()))
					.param("trigger", trigger.name())
					.update();
			var run = jdbc.sql("""
						SELECT id, completed_at IS NOT NULL OR stop_reason IS NOT NULL AS closed FROM pipeline_run
						WHERE pipeline_id = :pipelineId AND repository_location = :location AND revision = :revision
						FOR UPDATE
						""")
					.param("pipelineId", pipelineJob.pipelineId().value())
					.param("location", source.location().toString())
					.param("revision", source.revision())
					.query((row, number) -> new RunLink(row.getLong("id"), row.getBoolean("closed"))).single();
			if (run.closed() && find(job.id()).isEmpty()) {
				throw new InvalidExecutionPlanException("Cannot add steps to a stopping or completed run");
			}
			return record(job, run.id(), pipelineJob.stepName(), pipelineJob.position(), pipelineJob.dependsOn());
		}), "transaction produced no result");
	}

	private record RunLink(long id, boolean closed) { }

	private Job record(Job job, Long runId, String stepName, Integer position, List<JobId> dependencies) {
		if (job.status() != JobStatus.CREATED) {
			throw new IllegalArgumentException("Only a newly created Job can be recorded");
		}
		validateLocation(job.repository().location());
		int inserted = jdbc.sql("""
						INSERT INTO job (id, pipeline_run_id, step_name, step_position, step_dependencies,
						                 repository_location, revision, command_json, working_directory,
						                 status, created_at)
						VALUES (:id, :runId, :stepName, :position, CAST(:dependencies AS jsonb), :location, :revision,
						        CAST(:command AS jsonb), :workingDirectory, 'CREATED', :createdAt)
						ON CONFLICT (id) DO NOTHING
						""")
				.param("id", job.id().value())
				.param("runId", runId, Types.BIGINT)
				.param("stepName", stepName, Types.VARCHAR)
				.param("position", position, Types.INTEGER)
				.param("dependencies", dependencies == null ? null : dependenciesColumn(dependencies), Types.VARCHAR)
				.param("location", job.repository().location().toString())
				.param("revision", job.repository().revision())
				.param("command", json.writeValueAsString(job.execution().command()))
				.param("workingDirectory", job.execution().workingDirectory())
				.param("createdAt", toColumn(job.createdAt()))
				.update();
		if (inserted == 1) {
			return job;
		}

		var existing = find(job.id()).orElseThrow();
		if (!existing.repository().equals(job.repository()) || !existing.execution().equals(job.execution())) {
			throw new IllegalStateException("Job " + job.id().value() + " already has another definition");
		}
		if (runId != null) {
			// An existing link can move within the step order, but keeps its recorded prerequisites.
			var linked = jdbc.sql("""
						UPDATE job SET pipeline_run_id = :runId, step_name = :stepName, step_position = :position,
						               step_dependencies = COALESCE(step_dependencies, CAST(:dependencies AS jsonb))
						WHERE id = :id AND (pipeline_run_id IS NULL
						    OR (pipeline_run_id = :runId AND step_name = :stepName
						        AND step_dependencies = CAST(:dependencies AS jsonb)))
						""")
					.param("runId", runId).param("stepName", stepName).param("position", position)
					.param("dependencies", dependenciesColumn(dependencies))
					.param("id", job.id().value()).update();
			if (linked != 1) {
				throw new IllegalStateException("Job " + job.id().value()
						+ " already belongs to another pipeline step or has other dependencies");
			}
		}
		return existing;
	}

	@Override
	public Optional<Job> find(JobId jobId) {
		Objects.requireNonNull(jobId, "jobId must not be null");
		return jdbc.sql(JOB_COLUMNS).param("id", jobId.value()).query(this::toJob).optional();
	}

	@Override
	public <R> Optional<R> update(JobId jobId, Function<Job, R> change) {
		Objects.requireNonNull(jobId, "jobId must not be null");
		Objects.requireNonNull(change, "change must not be null");
		return Objects.requireNonNull(transactions.execute(transaction -> {
			var locked = jdbc.sql(JOB_COLUMNS + "FOR UPDATE")
					.param("id", jobId.value()).query(this::toJob).optional();
			if (locked.isEmpty()) {
				return Optional.<R>empty();
			}
			var job = locked.get();
			R result = Objects.requireNonNull(change.apply(job), "change must not return null");
			var assignment = job.runnerAssignment().orElse(null);
			var failure = job.failure().orElse(null);
			jdbc.sql("""
						UPDATE job SET status = :status, queued_at = :queuedAt, started_at = :startedAt,
						               completed_at = :completedAt, runner_id = :runnerId,
						               runner_instance_id = :instanceId, failure_code = :failureCode,
						               failure_message = :failureMessage, exit_code = :exitCode
						WHERE id = :id
						""")
					.param("status", job.status().name())
					.param("queuedAt", toColumn(job.queuedAt().orElse(null)), Types.TIMESTAMP_WITH_TIMEZONE)
					.param("startedAt", toColumn(job.startedAt().orElse(null)), Types.TIMESTAMP_WITH_TIMEZONE)
					.param("completedAt", toColumn(job.completedAt().orElse(null)), Types.TIMESTAMP_WITH_TIMEZONE)
					.param("runnerId", assignment == null ? null : assignment.runnerId(), Types.VARCHAR)
					.param("instanceId", assignment == null ? null : assignment.instanceId(), Types.VARCHAR)
					.param("failureCode", failure == null ? null : failure.code(), Types.VARCHAR)
					.param("failureMessage", failure == null ? null : failure.message(), Types.VARCHAR)
					.param("exitCode", job.exit().isPresent() ? job.exit().getAsInt() : null, Types.INTEGER)
					.param("id", jobId.value()).update();
			return Optional.of(result);
		}), "transaction produced no result");
	}

	@Override
	public List<PipelineJobReference> findByPipeline(PipelineId pipelineId, RepositoryReference source) {
		Objects.requireNonNull(pipelineId, "pipelineId must not be null");
		Objects.requireNonNull(source, "source must not be null");
		return jdbc.sql(REFERENCE_COLUMNS + """
				WHERE r.pipeline_id = :pipelineId AND r.repository_location = :location AND r.revision = :revision
				ORDER BY j.step_position, j.id
				""")
				.param("pipelineId", pipelineId.value())
				.param("location", source.location().toString()).param("revision", source.revision())
				.query(JdbcJobStore::toReference).list();
	}

	@Override
	public List<PipelineStepStatus> findPipelineStepStatuses(PipelineId pipelineId, RepositoryReference source) {
		Objects.requireNonNull(pipelineId, "pipelineId must not be null");
		Objects.requireNonNull(source, "source must not be null");
		return jdbc.sql("""
				SELECT r.pipeline_id, j.step_position, j.step_name, j.id, j.status, j.step_dependencies,
				       j.runner_id IS NOT NULL AS runner_assigned, j.legacy_step_order
				FROM job j JOIN pipeline_run r ON r.id = j.pipeline_run_id
				WHERE r.pipeline_id = :pipelineId AND r.repository_location = :location AND r.revision = :revision
				ORDER BY j.step_position, j.id
				""")
				.param("pipelineId", pipelineId.value()).param("location", source.location().toString())
				.param("revision", source.revision())
				.query((row, number) -> new PipelineStepStatus(toReference(row, number),
						JobStatus.valueOf(row.getString("status")), fromDependenciesColumn(row.getString("step_dependencies")),
						row.getBoolean("runner_assigned"), row.getBoolean("legacy_step_order"))).list();
	}

	@Override
	public Optional<PipelineJobReference> findPipelineJob(JobId jobId) {
		Objects.requireNonNull(jobId, "jobId must not be null");
		return jdbc.sql(REFERENCE_COLUMNS + "WHERE j.id = :id").param("id", jobId.value())
				.query(JdbcJobStore::toReference).optional();
	}

	@Override
	public List<PipelineJobReference> findByRepository(URI location) {
		Objects.requireNonNull(location, "location must not be null");
		return jdbc.sql(REFERENCE_COLUMNS + "WHERE r.repository_location = :value ORDER BY r.created_at, j.step_position, j.id")
				.param("value", location.toString()).query(JdbcJobStore::toReference).list();
	}

	@Override
	public List<PipelineJobReference> findBySource(RepositoryReference source) {
		Objects.requireNonNull(source, "source must not be null");
		return jdbc.sql(REFERENCE_COLUMNS + """
				WHERE r.repository_location = :location AND r.revision = :revision
				ORDER BY r.created_at, j.step_position, j.id
				""")
				.param("location", source.location().toString()).param("revision", source.revision())
				.query(JdbcJobStore::toReference).list();
	}

	@Override
	public List<JobId> findQueuedUnassignedAfter(JobId after) {
		return jdbc.sql("""
				SELECT id FROM job
				WHERE pipeline_run_id IS NOT NULL AND status = 'QUEUED' AND runner_id IS NULL
				  AND (CAST(:afterId AS uuid) IS NULL OR id > CAST(:afterId AS uuid))
				ORDER BY id LIMIT 64
				""")
				.param("afterId", after == null ? null : after.value(), Types.OTHER)
				.query((row, number) -> new JobId(row.getObject("id", UUID.class))).list();
	}

	private Job toJob(ResultSet row, int rowNumber) throws SQLException {
		var source = new RepositoryReference(URI.create(row.getString("repository_location")), row.getString("revision"));
		var execution = new ExecutionDefinition(
				Arrays.asList(json.readValue(row.getString("command_json"), String[].class)),
				row.getString("working_directory"));
		var job = Job.create(new JobId(row.getObject("id", UUID.class)), source, execution,
				fromColumn(row, "created_at"));
		var status = JobStatus.valueOf(row.getString("status"));
		if (status != JobStatus.CREATED && fromColumn(row, "queued_at") != null) {
			job.queue(fromColumn(row, "queued_at"));
		}
		var assignment = row.getString("runner_id") == null ? null
				: new RunnerAssignment(row.getString("runner_id"), row.getString("runner_instance_id"));
		if (assignment != null && job.status() == JobStatus.QUEUED) {
			job.assign(assignment);
		}
		if (fromColumn(row, "started_at") != null) {
			job.start(assignment, fromColumn(row, "started_at"));
		}
		if (status == JobStatus.SUCCEEDED) {
			job.succeed(fromColumn(row, "completed_at"), row.getObject("exit_code", Integer.class));
		} else if (status == JobStatus.FAILED) {
			job.fail(new JobFailure(row.getString("failure_code"), row.getString("failure_message"),
					row.getObject("exit_code", Integer.class)), fromColumn(row, "completed_at"));
		} else if (status == JobStatus.CANCELLED) {
			job.cancel(fromColumn(row, "completed_at"));
		} else if (status == JobStatus.SKIPPED) {
			job.skip(fromColumn(row, "completed_at"));
		}
		return job;
	}

	/** Dependencies are stored as a JSON array of Job identities, in the step's dependency order. */
	private String dependenciesColumn(List<JobId> dependencies) {
		return json.writeValueAsString(dependencies.stream().map(dependency -> dependency.value().toString()).toList());
	}

	private List<JobId> fromDependenciesColumn(String column) {
		return Arrays.stream(json.readValue(column, String[].class))
				.map(dependency -> new JobId(UUID.fromString(dependency))).toList();
	}

	private static PipelineJobReference toReference(ResultSet row, int rowNumber) throws SQLException {
		return new PipelineJobReference(new PipelineId(row.getObject("pipeline_id", UUID.class)),
				row.getInt("step_position"), row.getString("step_name"), new JobId(row.getObject("id", UUID.class)));
	}

	private static OffsetDateTime toColumn(Instant instant) {
		return instant == null ? null : OffsetDateTime.ofInstant(instant.truncatedTo(ChronoUnit.MICROS), ZoneOffset.UTC);
	}

	private static Instant fromColumn(ResultSet row, String column) throws SQLException {
		var value = row.getObject(column, OffsetDateTime.class);
		return value == null ? null : value.toInstant();
	}

	private static void validateLocation(URI location) {
		if (location.getRawUserInfo() != null || location.getRawQuery() != null || location.getRawFragment() != null) {
			throw new IllegalArgumentException("Repository location must not contain credentials, query, or fragment");
		}
	}

}
