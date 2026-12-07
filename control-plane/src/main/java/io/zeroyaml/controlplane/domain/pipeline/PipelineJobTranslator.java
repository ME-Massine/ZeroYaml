package io.zeroyaml.controlplane.domain.pipeline;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

import io.zeroyaml.controlplane.domain.job.Job;
import io.zeroyaml.controlplane.domain.job.JobId;

/**
 * Turns a {@link Pipeline} into the executable Jobs that carry it out: one Job
 * per step, in step order, each carrying the identities of the Jobs this plan
 * creates for the steps it depends on.
 *
 * <p>Each Job runs the step's {@link PipelineStep#execution()} against the
 * pipeline's {@link Pipeline#source()}, so the repository location and revision
 * are carried unchanged. Jobs start in
 * {@link io.zeroyaml.controlplane.domain.job.JobStatus#CREATED}; queuing them,
 * selecting a Runner, and dispatching belong to the application boundary.</p>
 *
 * <p>Identity rule: a Job identity is a name-based UUID over the pipeline
 * identity, the step name, the source, and the step's execution (command and
 * working directory), so an identity always implies one Job definition. A
 * repeated webhook delivery or an inference retry for the same plan yields the
 * same identities, which lets the application layer recognize Jobs it already
 * recorded. A changed plan for the same revision yields new identities for the
 * steps whose execution or prerequisite Job identities changed. Earlier Jobs
 * retain their prerequisites. A step can share a Job across plans when its
 * execution and prerequisites are identical.
 * Step names are unique within a pipeline, so the identities within one pipeline are distinct.</p>
 *
 * <p>The translation is a pure function of its arguments: it records nothing,
 * selects no Runner, and performs no I/O.</p>
 */
public final class PipelineJobTranslator {

	/**
	 * Creates the Jobs for every step of {@code pipeline}.
	 *
	 * @param pipeline validated pipeline to execute
	 * @param createdAt creation timestamp shared by every Job
	 * @return one Job per step, ordered as {@link Pipeline#steps()}; unmodifiable
	 */
	public List<PipelineJob> translate(Pipeline pipeline, Instant createdAt) {
		return translate(pipeline, createdAt, Map.of());
	}

	/**
	 * Translates a plan, reusing pre-V4 Job identities where their recorded
	 * dependencies match the plan. This keeps redeliveries of migrated runs
	 * idempotent.
	 *
	 * @param pipeline validated pipeline to execute
	 * @param createdAt creation timestamp shared by every Job
	 * @param recordedDependencies dependencies of already recorded Jobs in the run
	 * @return one Job per step in pipeline order
	 */
	public List<PipelineJob> translate(Pipeline pipeline, Instant createdAt,
			Map<JobId, List<JobId>> recordedDependencies) {
		return translate(pipeline, createdAt, recordedDependencies, Map.of());
	}

	/** Preserves migrated identities only for a matching prefix in the old strict execution order. */
	public List<PipelineJob> translate(Pipeline pipeline, Instant createdAt,
			Map<JobId, List<JobId>> recordedDependencies, Map<JobId, Integer> legacyPositions) {
		Objects.requireNonNull(pipeline, "pipeline must not be null");
		Objects.requireNonNull(createdAt, "createdAt must not be null");
		Objects.requireNonNull(recordedDependencies, "recordedDependencies must not be null");

		var jobs = new ArrayList<PipelineJob>(pipeline.steps().size());
		var jobIdsByStep = new HashMap<String, JobId>();
		var position = 1;
		var legacyPrefix = true;
		String previousStep = null;
		for (var step : pipeline.steps()) {
			// Pipeline guarantees every dependency names an earlier step, so it is already resolved.
			var dependsOn = step.dependsOn().stream().map(jobIdsByStep::get).toList();
			var seed = jobSeed(pipeline, step);
			var originalId = jobId(seed);
			var id = originalId;
			var legacyPosition = legacyPositions.get(originalId);
			// Requiring the previous step (which itself follows the same rule) preserves the
			// old strict order without mistaking a new parallel or reordered plan for a replay.
			legacyPrefix = legacyPrefix && legacyPosition != null && legacyPosition == position
					&& (previousStep == null || step.dependsOn().contains(previousStep));
			if (legacyPrefix) {
				dependsOn = recordedDependencies.get(originalId);
			} else if (legacyPosition != null || !dependsOn.equals(recordedDependencies.getOrDefault(originalId, List.of()))) {
				seed.append("|dependencies");
				dependsOn.forEach(dependency -> append(seed, dependency.value().toString()));
				id = jobId(seed);
			}
			var job = Job.create(id, pipeline.source(), step.execution(), createdAt);
			jobIdsByStep.put(step.name(), job.id());
			previousStep = step.name();
			jobs.add(new PipelineJob(pipeline.id(), position++, step.name(), job, dependsOn));
		}
		return List.copyOf(jobs);
	}

	private static StringBuilder jobSeed(Pipeline pipeline, PipelineStep step) {
		var seed = new StringBuilder("pipeline-job:").append(pipeline.id().value());
		append(seed, step.name());
		append(seed, pipeline.source().location().toString());
		append(seed, pipeline.source().revision());
		append(seed, step.execution().workingDirectory());
		step.execution().command().forEach(argument -> append(seed, argument));
		return seed;
	}

	private static JobId jobId(StringBuilder seed) {
		return new JobId(UUID.nameUUIDFromBytes(seed.toString().getBytes(StandardCharsets.UTF_8)));
	}

	// Length prefixes keep distinct inputs from sharing a seed, whatever characters a field contains.
	private static void append(StringBuilder seed, String field) {
		seed.append('|').append(field.length()).append(':').append(field);
	}
}
