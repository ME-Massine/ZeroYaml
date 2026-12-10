package io.zeroyaml.controlplane.runner;

/**
 * Why a Runner declined a dispatched Job.
 */
public enum JobRejectionReason {

	/** The Runner does not implement the protocol version used by this Control Plane. */
	UNSUPPORTED_PROTOCOL_VERSION,

	/** The Runner is not accepting work, so the Job may be dispatched elsewhere. */
	RUNNER_UNAVAILABLE,
	/** Transient slot backpressure. Wait within the run deadline without charging retries. */
	AT_CAPACITY,
	/** Cleanup is unconfirmed. Hold dispatch until readiness recovers or the run deadline expires. */
	QUARANTINED,
	/** The execution deadline expired before admission. Do not retry the Job. */
	DEADLINE_EXPIRED,

	/**
	 * The Runner reported a reason this Control Plane version does not know.
	 * Rejection reasons evolve additively, so an unknown value must be treated
	 * as a refusal rather than as an acceptance.
	 */
	UNKNOWN
}
