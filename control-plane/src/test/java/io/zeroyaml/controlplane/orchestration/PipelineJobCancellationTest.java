package io.zeroyaml.controlplane.orchestration;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import java.time.Clock;
import java.util.ArrayDeque;
import org.junit.jupiter.api.Test;
import io.zeroyaml.controlplane.domain.job.JobId;
import io.zeroyaml.controlplane.domain.job.RunnerAssignment;
import io.zeroyaml.controlplane.execution.JobStore;
import io.zeroyaml.controlplane.runner.RunnerClient;

class PipelineJobCancellationTest {
	@Test
	void signalsAreSubmittedWithoutBlockingTheCaller() {
		var jobs = mock(JobStore.class);
		var runner = mock(RunnerClient.class);
		var pending = new ArrayDeque<Runnable>();
		var cancellations = new PipelineJobCancellation(jobs, runner, Clock.systemUTC(), pending::add);
		var id = JobId.newId();
		var assignment = new RunnerAssignment("runner", "instance");
		cancellations.signal(id, assignment, false);
		verifyNoInteractions(runner);
		pending.removeFirst().run();
		verify(runner).cancelJob(id, assignment);
	}
}
