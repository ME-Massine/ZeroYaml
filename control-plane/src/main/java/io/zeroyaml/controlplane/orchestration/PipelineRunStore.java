package io.zeroyaml.controlplane.orchestration;

import java.net.URI;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.support.TransactionTemplate;

import io.zeroyaml.controlplane.domain.job.JobId;
import io.zeroyaml.controlplane.domain.job.RepositoryReference;
import io.zeroyaml.controlplane.domain.pipeline.PipelineId;
import io.zeroyaml.controlplane.domain.pipeline.PipelineStatus;

/** Persists run decisions and dispatch metadata alongside the existing Job rows. */
@Repository
class PipelineRunStore {

	private static final String RUN_COLUMNS = """
			SELECT id, pipeline_id, repository_location, revision, created_at, status, stop_reason, failure_code
			FROM pipeline_run
			""";

	private final JdbcClient jdbc;
	private final TransactionTemplate transactions;

	PipelineRunStore(JdbcClient jdbc, TransactionTemplate transactions) {
		this.jdbc = jdbc;
		this.transactions = transactions;
	}

	Optional<Run> find(long id) {
		return jdbc.sql(RUN_COLUMNS + "WHERE id = :id").param("id", id).query(this::toRun).optional();
	}

	List<Run> openAfter(long after) {
		return jdbc.sql(RUN_COLUMNS + "WHERE completed_at IS NULL AND id > :after ORDER BY id LIMIT 64")
				.param("after", after).query(this::toRun).list();
	}

	<R> Optional<R> locked(long id, Function<Run, R> change) {
		return transactions.execute(tx -> jdbc.sql(RUN_COLUMNS + "WHERE id = :id FOR UPDATE")
				.param("id", id).query(this::toRun).optional().map(change));
	}

	<R> Optional<R> locked(PipelineId pipeline, RepositoryReference source, Function<Run, R> change) {
		return transactions.execute(tx -> jdbc.sql(RUN_COLUMNS + """
				WHERE pipeline_id = :pipeline AND repository_location = :location AND revision = :revision FOR UPDATE
				""").param("pipeline", pipeline.value()).param("location", source.location().toString())
				.param("revision", source.revision()).query(this::toRun).optional().map(change));
	}

	/** Records the first stop request while the run lock is held. */
	void requestStop(long id, StopReason reason) {
		jdbc.sql("UPDATE pipeline_run SET stop_reason = :reason WHERE id = :id AND stop_reason IS NULL")
				.param("id", id).param("reason", reason.name()).update();
	}

	void recordStatus(long id, PipelineStatus status, String failureCode, Instant completedAt) {
		jdbc.sql("""
				UPDATE pipeline_run SET status = :status, failure_code = :failure, completed_at = :completed
				WHERE id = :id AND completed_at IS NULL
				""").param("id", id).param("status", status.name()).param("failure", failureCode, Types.VARCHAR)
				.param("completed", column(completedAt), Types.TIMESTAMP_WITH_TIMEZONE).update();
	}

	Dispatch dispatch(JobId job) {
		return jdbc.sql("""
				SELECT dispatch_attempts, execution_deadline, dispatch_retry_at, dispatch_failure_code, dispatch_confirmed
				FROM job WHERE id = :id
				""").param("id", job.value()).query((row, number) -> new Dispatch(
						row.getInt("dispatch_attempts"), instant(row, "execution_deadline"),
						instant(row, "dispatch_retry_at"), row.getString("dispatch_failure_code"), row.getBoolean("dispatch_confirmed"))).single();
	}

	void recordDispatch(JobId job, Dispatch dispatch) {
		jdbc.sql("""
				UPDATE job SET dispatch_attempts = :attempts, execution_deadline = :deadline,
				               dispatch_retry_at = :retryAt, dispatch_failure_code = :failure, dispatch_confirmed = :confirmed
				WHERE id = :id
				""").param("id", job.value()).param("attempts", dispatch.attempts())
				.param("deadline", column(dispatch.deadline()), Types.TIMESTAMP_WITH_TIMEZONE)
				.param("retryAt", column(dispatch.retryAt()), Types.TIMESTAMP_WITH_TIMEZONE)
				.param("failure", dispatch.failureCode(), Types.VARCHAR).param("confirmed", dispatch.confirmed()).update();
	}

	boolean claimCancellation(JobId job, Instant now) {
		return jdbc.sql("""
				UPDATE job SET cancellation_signalled_at = :now
				WHERE id = :id AND status NOT IN ('SUCCEEDED', 'FAILED', 'CANCELLED', 'SKIPPED')
				  AND (cancellation_signalled_at IS NULL OR cancellation_signalled_at <= :before)
				""").param("id", job.value()).param("now", column(now))
				.param("before", column(now.minusSeconds(30))).update() == 1;
	}

	void confirm(JobId job) {
		jdbc.sql("UPDATE job SET dispatch_confirmed = TRUE WHERE id = :id AND execution_deadline IS NOT NULL")
				.param("id", job.value()).update();
	}

	private Run toRun(ResultSet row, int number) throws SQLException {
		var stop = row.getString("stop_reason");
		return new Run(row.getLong("id"), new PipelineId(row.getObject("pipeline_id", UUID.class)),
				new RepositoryReference(URI.create(row.getString("repository_location")), row.getString("revision")),
				instant(row, "created_at"), PipelineStatus.valueOf(row.getString("status")),
				stop == null ? null : StopReason.valueOf(stop), row.getString("failure_code"));
	}

	private static Instant instant(ResultSet row, String field) throws SQLException {
		var time = row.getObject(field, OffsetDateTime.class);
		return time == null ? null : time.toInstant();
	}

	private static OffsetDateTime column(Instant time) {
		return time == null ? null : time.atOffset(ZoneOffset.UTC);
	}

	enum StopReason { USER_CANCELLED, RUN_TIMEOUT }

	record Run(long id, PipelineId pipeline, RepositoryReference source, Instant createdAt, PipelineStatus status,
			StopReason stopReason, String failureCode) { }

	record Dispatch(int attempts, Instant deadline, Instant retryAt, String failureCode, boolean confirmed) { }
}
