package io.zeroyaml.controlplane.execution;

import java.time.Clock;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import io.zeroyaml.controlplane.domain.job.RepositoryReference;
import io.zeroyaml.controlplane.domain.pipeline.Pipeline;
import io.zeroyaml.controlplane.domain.pipeline.PipelineJob;
import io.zeroyaml.controlplane.domain.pipeline.PipelineJobTranslator;
import io.zeroyaml.controlplane.domain.pipeline.PipelineStep;
import io.zeroyaml.controlplane.domain.pipeline.PipelineTrigger;
import io.zeroyaml.controlplane.events.JobLifecycleEvent;
import io.zeroyaml.controlplane.events.JobLifecycleEventPublisher;

/**
 * Creates and records the executable Jobs for an inferred pipeline.
 *
 * <p>This is the orchestration seam between a decided plan and execution. The
 * domain {@link PipelineJobTranslator} builds one Job per step; this service
 * records them in the {@link JobStore}. It neither selects a Runner nor
 * dispatches anything, and the Jobs stay in
 * {@link io.zeroyaml.controlplane.domain.job.JobStatus#CREATED}.</p>
 *
 * <p>Idempotency: a Job identity is derived from the pipeline identity, the
 * step name, the source, the step's execution, and its prerequisite Jobs. A
 * repeated webhook delivery or an inference retry for the
 * same plan therefore maps to Jobs that are already recorded; those are
 * returned as recorded and never duplicated or reset, whatever state they have
 * reached. Each Job is recorded through {@link JobStore#recordIfAbsent}, so
 * concurrent calls for the same plan record each Job exactly once, and a call
 * that finds only some Jobs recorded, for example after an earlier call failed
 * part-way, records the missing ones.</p>
 *
 * <p>A changed plan for the same revision, for example after an inference rule
 * changed, yields new identities for steps with different execution or
 * prerequisites. Its new Jobs are
 * recorded next to the earlier plan's Jobs, which stay untouched and are not
 * part of the result. Deciding whether the earlier plan's Jobs must be stopped
 * or superseded belongs to the Phase 3 pipeline lifecycle.</p>
 *
 * <p>Each Job this call records publishes one {@code job.accepted} event after
 * {@link JobStore#recordIfAbsent} has committed it. A Job that was already
 * recorded publishes nothing, so a repeated delivery repeats no event.</p>
 */
@Service
public class PipelineJobCreationService {

	private static final Logger log = LoggerFactory.getLogger(PipelineJobCreationService.class);
	private static final Pattern EDGE_WHITESPACE = Pattern.compile("(?U)\\A\\s++|(?<!\\s)\\s++\\z");
	private static final Set<String> SOURCE_SCHEMES = Set.of("https", "http", "file");
	private static final Pattern SOURCE_REVISION = Pattern.compile("[0-9A-Za-z][0-9A-Za-z._/-]{0,254}");
	private static final Pattern WINDOWS_ABSOLUTE_PATH = Pattern.compile("[A-Za-z]:[/\\\\]");

	private final JobStore jobs;
	private final JobLifecycleEventPublisher events;
	private final Clock clock;
	private final PipelineJobTranslator translator = new PipelineJobTranslator();

	@Autowired
	PipelineJobCreationService(JobStore jobs, JobLifecycleEventPublisher events) {
		this(jobs, events, Clock.systemUTC());
	}

	/**
	 * Accepts an explicit clock so tests can control creation times. The
	 * registration package already exposes a {@link Clock} bean, so a second one
	 * is not registered here; that would make injection by type ambiguous.
	 */
	PipelineJobCreationService(JobStore jobs, JobLifecycleEventPublisher events, Clock clock) {
		this.jobs = Objects.requireNonNull(jobs, "jobs must not be null");
		this.events = Objects.requireNonNull(events, "events must not be null");
		this.clock = Objects.requireNonNull(clock, "clock must not be null");
	}

	/**
	 * Validates the source and every step before recording Jobs, skipping Jobs
	 * that are already recorded.
	 *
	 * @param pipeline pipeline with a validated dependency graph
	 * @return a reference to the recorded Job of every step, in pipeline order, and how many were
	 *         new; callers read the Jobs through {@link JobStore#find} and change them only through
	 *         {@link JobStore#update}
	 * @throws InvalidExecutionPlanException if the source or a step is unsupported by the Runner
	 */
	public PipelineJobCreation createJobs(Pipeline pipeline) {
		return createJobs(pipeline, PipelineTrigger.UNKNOWN);
	}

	/** Records the plan and the source that triggered its first creation. */
	public PipelineJobCreation createJobs(Pipeline pipeline, PipelineTrigger trigger) {
		Objects.requireNonNull(pipeline, "pipeline must not be null");
		Objects.requireNonNull(trigger, "trigger must not be null");
		validateSource(pipeline.source());
		pipeline.steps().forEach(PipelineJobCreationService::validateExecution);

		var existing = jobs.findPipelineStepStatuses(pipeline.id(), pipeline.source());
		var recordedDependencies = existing.stream()
				.collect(Collectors.toMap(step -> step.reference().jobId(), JobStore.PipelineStepStatus::dependsOn));
		var legacyPositions = existing.stream().filter(JobStore.PipelineStepStatus::legacyStepOrder)
				.collect(Collectors.toMap(step -> step.reference().jobId(), step -> step.reference().position()));
		var planned = translator.translate(pipeline, clock.instant(), recordedDependencies, legacyPositions);
		var created = new ArrayList<PipelineJob>();
		jobs.recordPlan(planned, trigger, step -> {
			created.add(step);
			events.publish(JobLifecycleEvent.accepted(step));
		});
		var references = planned.stream().map(step -> new PipelineJobReference(
				step.pipelineId(), step.position(), step.stepName(), step.job().id())).toList();
		var creation = new PipelineJobCreation(pipeline.id(), references, created.size());
		logCreation(pipeline, creation);
		return creation;
	}

	private static void validateSource(RepositoryReference source) {
		// Keep these static checks aligned with resolveSource in the Runner sandbox.
		var location = source.location();
		var scheme = location.getScheme().toLowerCase(Locale.ROOT);
		if (!SOURCE_SCHEMES.contains(scheme)) {
			throw new InvalidExecutionPlanException("source.location scheme must be https, http, or file");
		}
		if (scheme.equals("file")) {
			var authority = location.getRawAuthority();
			if (authority != null && !authority.equals("localhost")) {
				throw new InvalidExecutionPlanException("source.location file authority must be empty or localhost");
			}
			var path = location.getPath();
			// The Runner removes the URI's leading slash from drive-qualified paths.
			if (path != null && path.length() >= 3 && path.startsWith("/") && path.charAt(2) == ':') {
				path = path.substring(1);
			}
			if (path == null || !(path.startsWith("/") || WINDOWS_ABSOLUTE_PATH.matcher(path).lookingAt())) {
				throw new InvalidExecutionPlanException("source.location file path must be absolute");
			}
		} else if (location.getHost() == null) {
			throw new InvalidExecutionPlanException("source.location must include a host for http and https");
		}
		var revision = EDGE_WHITESPACE.matcher(source.revision()).replaceAll("");
		if (!SOURCE_REVISION.matcher(revision).matches()) {
			throw new InvalidExecutionPlanException(
					"source.revision must be a commit SHA or plain reference of at most 255 characters starting with a letter or digit");
		}
	}

	private static void validateExecution(PipelineStep step) {
		var execution = step.execution();
		var command = execution.command();
		for (int index = 0; index < command.size(); index++) {
			var argument = command.get(index);
			if (argument.indexOf('\0') >= 0 || EDGE_WHITESPACE.matcher(argument).matches()) {
				throw new InvalidExecutionPlanException(
						"step " + step.name() + " execution.command[" + index + "] must be nonblank and contain no NUL");
			}
		}

		// Match the Runner sandbox's path rules regardless of the Control Plane's host OS.
		var directory = EDGE_WHITESPACE.matcher(execution.workingDirectory()).replaceAll("").replace('\\', '/');
		var field = "step " + step.name() + " execution.workingDirectory";
		if (directory.isEmpty() || directory.indexOf('\0') >= 0) {
			throw new InvalidExecutionPlanException(field + " must be nonblank and contain no NUL");
		}
		if (directory.startsWith("/") || directory.contains(":") || Arrays.asList(directory.split("/")).contains("..")) {
			throw new InvalidExecutionPlanException(field + " must be repository-relative with no colon or '..' path segment");
		}
	}

	/**
	 * Records one audit line per call. The repository location is left out
	 * because it can embed credentials; the pipeline identity is enough to
	 * correlate the Jobs with the push that produced them.
	 */
	private static void logCreation(Pipeline pipeline, PipelineJobCreation creation) {
		if (creation.alreadyRecorded()) {
			log.info("Pipeline {}: all {} Jobs were already recorded", pipeline.id().value(), creation.jobs().size());
		} else {
			log.info("Pipeline {}: recorded {} of {} Jobs",
					pipeline.id().value(), creation.createdCount(), creation.jobs().size());
		}
	}
}
