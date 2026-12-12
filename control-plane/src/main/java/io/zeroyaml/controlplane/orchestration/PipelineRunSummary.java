package io.zeroyaml.controlplane.orchestration;

import java.util.List;
import java.util.UUID;

import io.zeroyaml.controlplane.domain.job.JobStatus;
import io.zeroyaml.controlplane.domain.pipeline.PipelineStatus;
import io.zeroyaml.controlplane.domain.pipeline.PipelineTrigger;
import io.zeroyaml.controlplane.orchestration.PipelineRunStore.StopReason;

/** The version 1 read representation of a pipeline run and its recorded Jobs. */
record PipelineRunSummary(long id, PipelineStatus status, StopReason stopReason, String failureCode,
		String commit, PipelineTrigger trigger, long durationMs, List<JobOutcome> jobs) {

	record JobOutcome(UUID id, String stepName, int position, JobStatus status, String failureCode, Integer exitCode) { }
}
