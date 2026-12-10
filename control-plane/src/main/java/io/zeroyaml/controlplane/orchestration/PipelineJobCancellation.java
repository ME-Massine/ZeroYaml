package io.zeroyaml.controlplane.orchestration;

import java.time.Clock;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import io.zeroyaml.controlplane.domain.job.JobId;
import io.zeroyaml.controlplane.domain.job.RunnerAssignment;
import io.zeroyaml.controlplane.execution.JobStore;
import io.zeroyaml.controlplane.runner.RunnerClient;

/** Delivers deadline-bounded cancellation RPCs without blocking pipeline orchestration. */
@Component
class PipelineJobCancellation {
	private static final Logger log = LoggerFactory.getLogger(PipelineJobCancellation.class);
	private final JobStore jobs;
	private final RunnerClient runner;
	private final Clock clock;
	private final Executor worker;

	@Autowired
	PipelineJobCancellation(JobStore jobs, RunnerClient runner, Clock clock) {
		this(jobs, runner, clock, new ThreadPoolExecutor(2, 2, 0, TimeUnit.SECONDS,
				new ArrayBlockingQueue<>(64), task -> {
					var thread = new Thread(task, "pipeline-job-cancellation");
					thread.setDaemon(true);
					return thread;
				}, new ThreadPoolExecutor.AbortPolicy()));
	}

	PipelineJobCancellation(JobStore jobs, RunnerClient runner, Clock clock, Executor worker) {
		this.jobs = jobs;
		this.runner = runner;
		this.clock = clock;
		this.worker = worker;
	}

	void signal(JobId id, RunnerAssignment assignment, boolean confirmed) {
		try {
			worker.execute(() -> deliver(id, assignment, confirmed));
		} catch (RejectedExecutionException exception) {
			log.warn("Cancellation queue is full or shutting down for job {}; a later scan will retry", id.value());
		}
	}

	private void deliver(JobId id, RunnerAssignment assignment, boolean confirmed) {
		try {
			if (!runner.cancelJob(id, assignment) && confirmed) {
				jobs.update(id, job -> {
					if (!job.status().isTerminal()) {
						var now = clock.instant();
						job.cancel(job.startedAt().filter(time -> time.isAfter(now)).orElse(now));
					}
					return job.status();
				});
			}
		} catch (RuntimeException exception) {
			log.warn("Could not signal cancellation of job {} ({})", id.value(), exception.getClass().getSimpleName());
		}
	}

	@PreDestroy
	void close() throws InterruptedException {
		if (worker instanceof ExecutorService service) {
			service.shutdown();
			if (!service.awaitTermination(10, TimeUnit.SECONDS)) {
				service.shutdownNow();
			}
		}
	}
}
