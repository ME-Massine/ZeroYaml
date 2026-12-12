package io.zeroyaml.controlplane.domain.pipeline;

/** The recorded source that initiated a pipeline run. */
public enum PipelineTrigger {
	/** The source was not recorded, including runs created before trigger tracking. */
	UNKNOWN,
	/** A verified GitHub branch push. */
	GITHUB_PUSH
}
