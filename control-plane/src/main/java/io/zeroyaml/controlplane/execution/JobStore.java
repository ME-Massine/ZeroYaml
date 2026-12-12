package io.zeroyaml.controlplane.execution;

import java.net.URI;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Consumer;
import java.util.function.Function;

import io.zeroyaml.controlplane.domain.job.Job;
import io.zeroyaml.controlplane.domain.job.JobId;
import io.zeroyaml.controlplane.domain.job.JobStatus;
import io.zeroyaml.controlplane.domain.job.RepositoryReference;
import io.zeroyaml.controlplane.domain.pipeline.PipelineId;
import io.zeroyaml.controlplane.domain.pipeline.PipelineJob;
import io.zeroyaml.controlplane.domain.pipeline.PipelineTrigger;

/**
 * The Control Plane's record of the Jobs it owns.
 *
 * <p>The interface exists so that Job state stays reachable through one
 * boundary while the storage technology is chosen separately.</p>
 */
public interface JobStore {

	/**
	 * Records a Job the Control Plane created.
	 *
	 * @param job Job to record
	 * @throws IllegalStateException when a Job with the same identity is already recorded
	 */
	default void add(Job job) {
		if (recordIfAbsent(job) != job) {
			throw new IllegalStateException("Job " + job.id().value() + " is already recorded");
		}
	}

	/**
	 * Records a Job unless a Job with the same identity is already recorded. The
	 * check and the insert are one atomic step, so concurrent callers recording
	 * the same identity record it exactly once.
	 *
	 * @param job Job to record
	 * @return the recorded Job: {@code job} itself when it was recorded by this call, otherwise
	 *         the Job already recorded under its identity, which is left unchanged
	 */
	Job recordIfAbsent(Job job);

	/** Records a Job and its pipeline step, keeping the prerequisites of an existing link. */
	Job recordIfAbsent(PipelineJob pipelineJob);

	/** Records a plan. The callback receives each newly recorded Job after it is committed. */
	default void recordPlan(List<PipelineJob> plan, PipelineTrigger trigger, Consumer<PipelineJob> accepted) {
		for (var step : plan) {
			if (recordIfAbsent(step) == step.job()) {
				accepted.accept(step);
			}
		}
	}

	/** Returns Jobs in step order for one pipeline identity and repository revision. */
	List<PipelineJobReference> findByPipeline(PipelineId pipelineId, RepositoryReference source);

	/** Reads ordered pipeline references and their current status together. */
	List<PipelineStepStatus> findPipelineStepStatuses(PipelineId pipelineId, RepositoryReference source);

	/** Looks up the pipeline link for a single Job. */
	Optional<PipelineJobReference> findPipelineJob(JobId jobId);

	/**
	 * A point-in-time step status with the step's recorded dependencies, which is
	 * what a scheduling decision needs; mutations still use {@link #update}.
	 *
	 * @param reference the step's Job
	 * @param status current status of the Job
	 * @param dependsOn Jobs that must succeed before the Job may start, as recorded when the
	 *        Job was first linked to the pipeline; copied defensively
	 * @param runnerAssigned whether the Job records a Runner assignment
	 * @param legacyStepOrder whether V4 backfilled this step from the old strict order
	 */
	record PipelineStepStatus(PipelineJobReference reference, JobStatus status, List<JobId> dependsOn,
			boolean runnerAssigned, boolean legacyStepOrder) {

		public PipelineStepStatus(PipelineJobReference reference, JobStatus status, List<JobId> dependsOn,
				boolean runnerAssigned) {
			this(reference, status, dependsOn, runnerAssigned, false);
		}

		public PipelineStepStatus {
			Objects.requireNonNull(reference, "reference must not be null");
			Objects.requireNonNull(status, "status must not be null");
			dependsOn = List.copyOf(dependsOn);
		}
	}

	/** Returns pipeline Jobs for a repository, ordered by creation time and step. */
	List<PipelineJobReference> findByRepository(URI location);

	/** Returns pipeline Jobs for one immutable repository revision. */
	List<PipelineJobReference> findBySource(RepositoryReference source);

	/** Returns at most 64 queued, unassigned pipeline Jobs after the given identity. */
	List<JobId> findQueuedUnassignedAfter(JobId after);

	/**
	 * Looks up a Job for reading.
	 *
	 * @param jobId identity to look up
	 * @return the Job, or empty when this Control Plane does not know it
	 */
	Optional<Job> find(JobId jobId);

	/**
	 * Applies {@code change} to the stored Job with exclusive access to it, so
	 * that two status reports for the same Job cannot interleave and leave the
	 * lifecycle half-applied. Changes to different Jobs stay independent.
	 *
	 * @param jobId Job to change
	 * @param change work to perform on the Job; it must not block, call back into the store,
	 *        or return {@code null}, which is reserved for an unknown Job
	 * @param <R> result produced by {@code change}
	 * @return the result of {@code change}, or empty when the Job is unknown
	 */
	<R> Optional<R> update(JobId jobId, Function<Job, R> change);
}
