package io.zeroyaml.controlplane.runner;

import java.time.Instant;

import io.zeroyaml.controlplane.domain.job.Job;
import io.zeroyaml.controlplane.domain.job.JobId;
import io.zeroyaml.controlplane.domain.job.RunnerAssignment;

/**
 * Control Plane boundary for the small set of Runner calls needed by this service.
 * Keeping callers behind this interface prevents application code from depending on
 * generated gRPC classes directly.
 */
public interface RunnerClient {

	RunnerPingResult ping(String message);

	RunnerInfo getInfo();

	/**
	 * Dispatches one executable Job to the Runner and returns its acknowledgment.
	 *
	 * <p>The call completes as soon as the Runner answers; it does not wait for
	 * execution. A Runner that declines a well-formed dispatch returns a rejected
	 * {@link JobDispatchResult}, while a transport failure or a request the
	 * Runner rejects as invalid raises {@link RunnerClientException}.</p>
	 *
	 * @param job Job to execute, already selected by the Control Plane
	 * @return the Runner acknowledgment for that Job
	 */
	JobDispatchResult dispatchJob(Job job);

	/** Dispatches with an enforced execution deadline. Unsupported adapters fail before sending work. */
	default JobDispatchResult dispatchJob(Job job, Instant deadline, boolean runDeadline) {
		throw new UnsupportedOperationException("Deadline-aware dispatch is unavailable");
	}

	/** Whether authenticated cancellation is configured. */
	default boolean cancellationEnabled() { return false; }

	/** Signals cancellation on the assigned Runner and reports whether cleanup is still pending. */
	default boolean cancelJob(JobId job, RunnerAssignment runner) {
		throw new UnsupportedOperationException("Runner cancellation is unavailable");
	}
}
