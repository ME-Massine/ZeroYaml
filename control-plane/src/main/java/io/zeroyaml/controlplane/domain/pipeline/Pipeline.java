package io.zeroyaml.controlplane.domain.pipeline;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import io.zeroyaml.controlplane.domain.job.RepositoryReference;

/**
 * Immutable plan describing what ZeroYAML runs for one repository revision.
 *
 * <p>A pipeline sits between repository inference and executable Jobs: it is the
 * ordered list of steps the Control Plane decided to run, and each step later
 * becomes one Job built from {@link #source()} and the step's execution. It is not
 * a workflow language: there are no triggers, matrices, reusable workflows, secret
 * definitions, or deployment graphs.</p>
 *
 * <p>Ordering rules: the plan keeps steps exactly in the supplied order, and every
 * dependency of a step must name an earlier step. The order is therefore always a
 * valid execution order and the dependencies can never form a cycle; executing
 * the steps belongs to the application boundary. Identity rules: a pipeline is
 * referenced by its {@link PipelineId}, and a step by its name, which is unique
 * within the pipeline. As an immutable value, two instances are equal only when
 * identity, source, and steps all match.</p>
 *
 * <p>Construction is the validation point. A pipeline with no steps, more than
 * 50 steps, two steps with the same name, or a dependency that does not name an
 * earlier step is rejected with an {@link IllegalArgumentException}, and a
 * missing step with a {@link NullPointerException}.</p>
 *
 * @param id pipeline identity
 * @param source repository and immutable revision every step runs against
 * @param steps ordered steps; copied defensively
 */
public record Pipeline(PipelineId id, RepositoryReference source, List<PipelineStep> steps) {

	/** Upper bound that keeps a pipeline, and the Jobs created from it, finite. */
	static final int MAX_STEPS = 50;

	public Pipeline {
		Objects.requireNonNull(id, "id must not be null");
		Objects.requireNonNull(source, "source must not be null");
		Objects.requireNonNull(steps, "steps must not be null");
		// Preserve null entries until validation can report their indices.
		steps = steps.stream().toList();
		if (steps.isEmpty()) {
			throw new IllegalArgumentException("steps must contain at least one step");
		}
		if (steps.size() > MAX_STEPS) {
			throw new IllegalArgumentException("steps must not contain more than " + MAX_STEPS + " steps");
		}
		validateDependencies(steps);
	}

	private static void validateDependencies(List<PipelineStep> steps) {
		var byName = new HashMap<String, PipelineStep>();
		for (int index = 0; index < steps.size(); index++) {
			var step = Objects.requireNonNull(steps.get(index), "steps[" + index + "] must not be null");
			if (byName.putIfAbsent(step.name(), step) != null) {
				throw new IllegalArgumentException("step names must be unique: " + step.name());
			}
		}

		var visiting = new HashSet<String>();
		var validated = new HashSet<String>();
		for (var step : steps) {
			visitDependencies(step, byName, visiting, validated);
		}

		// Acyclic plans must also be supplied in execution order.
		var earlier = new HashSet<String>();
		for (var step : steps) {
			for (var dependency : step.dependsOn()) {
				if (!earlier.contains(dependency)) {
					throw new IllegalArgumentException(
							"step " + step.name() + " dependsOn requires step " + dependency + " to appear earlier");
				}
			}
			earlier.add(step.name());
		}
	}

	private static void visitDependencies(PipelineStep step, Map<String, PipelineStep> byName,
			Set<String> visiting, Set<String> validated) {
		if (validated.contains(step.name())) {
			return;
		}
		visiting.add(step.name());
		for (var dependency : step.dependsOn()) {
			var prerequisite = byName.get(dependency);
			if (prerequisite == null) {
				throw new IllegalArgumentException(
						"step " + step.name() + " dependsOn references unknown step " + dependency);
			}
			if (visiting.contains(dependency)) {
				throw new IllegalArgumentException(
						"step " + step.name() + " dependsOn creates a cycle through step " + dependency);
			}
			visitDependencies(prerequisite, byName, visiting, validated);
		}
		visiting.remove(step.name());
		validated.add(step.name());
	}
}
