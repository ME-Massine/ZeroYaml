package io.zeroyaml.controlplane.orchestration;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.net.URI;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.boot.web.server.Ssl;
import org.springframework.boot.web.server.autoconfigure.ServerProperties;
import org.springframework.boot.web.server.autoconfigure.ServerProperties.ForwardHeadersStrategy;
import org.springframework.http.HttpHeaders;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import io.zeroyaml.controlplane.domain.job.JobStatus;
import io.zeroyaml.controlplane.domain.job.RepositoryReference;
import io.zeroyaml.controlplane.domain.pipeline.PipelineId;
import io.zeroyaml.controlplane.domain.pipeline.PipelineStatus;
import io.zeroyaml.controlplane.domain.pipeline.PipelineTrigger;
import io.zeroyaml.controlplane.orchestration.PipelineRunLifecycle.CancelResult;
import io.zeroyaml.controlplane.orchestration.PipelineRunStore.Run;
import io.zeroyaml.controlplane.orchestration.PipelineRunStore.StopReason;
import io.zeroyaml.controlplane.orchestration.PipelineRunSummary.JobOutcome;
import io.zeroyaml.controlplane.runner.JobCancellationProperties;

class PipelineRunControllerTest {

	private static final String PATH = "/api/v1/pipeline-runs/42";
	private static final String TOKEN = "t".repeat(32);
	private static final String KEY = "k".repeat(32);

	private final PipelineRunLifecycle lifecycle = mock(PipelineRunLifecycle.class);
	private final PipelineOrchestrator orchestrator = mock(PipelineOrchestrator.class);

	@Test
	void refusesUnauthenticatedOrPlaintextCancellation() throws Exception {
		var mvc = MockMvcBuilders.standaloneSetup(controller()).build();
		mvc.perform(post(PATH + "/cancel").header(HttpHeaders.AUTHORIZATION, "Bearer " + TOKEN))
				.andExpect(status().isForbidden());
		mvc.perform(post(PATH + "/cancel").secure(true).header(HttpHeaders.AUTHORIZATION, "Bearer invalid"))
				.andExpect(status().isUnauthorized());
		mvc.perform(get(PATH).header(HttpHeaders.AUTHORIZATION, "Bearer " + TOKEN))
				.andExpect(status().isForbidden());
		mvc.perform(get(PATH).secure(true)).andExpect(status().isUnauthorized())
				.andExpect(header().string(HttpHeaders.WWW_AUTHENTICATE, "Bearer"));
		verifyNoInteractions(lifecycle, orchestrator);
	}

	@Test
	void requestsCancellationAndReturnsDurableRunState() throws Exception {
		var run = new Run(42, PipelineId.newId(), new RepositoryReference(URI.create("https://example.test/repo.git"), "rev"),
				Instant.EPOCH, PipelineStatus.RUNNING, StopReason.USER_CANCELLED, null);
		when(lifecycle.cancel(42)).thenReturn(Optional.of(CancelResult.STOPPING));
		when(lifecycle.find(42)).thenReturn(Optional.of(run));
		var mvc = MockMvcBuilders.standaloneSetup(controller()).build();

		mvc.perform(post(PATH + "/cancel").secure(true).header(HttpHeaders.AUTHORIZATION, "Bearer " + TOKEN))
				.andExpect(status().isAccepted()).andExpect(jsonPath("$.stopReason").value("USER_CANCELLED"))
				.andExpect(jsonPath("$.jobs").doesNotHaveJsonPath());
		verify(orchestrator).reconcileRun(run.pipeline(), run.source());
	}

	@Test
	void readsTheVersionOneSummaryWithoutInternalExecutionDetails() throws Exception {
		var job = UUID.fromString("68b9e2ad-9f43-43fd-94ea-c3c8fefadc23");
		when(lifecycle.summary(42)).thenReturn(Optional.of(new PipelineRunSummary(42, PipelineStatus.FAILED,
				null, "NON_ZERO_EXIT", "abc123", PipelineTrigger.GITHUB_PUSH, 2500,
				List.of(new JobOutcome(job, "build", 1, JobStatus.FAILED, "NON_ZERO_EXIT", 1)))));
		var mvc = MockMvcBuilders.standaloneSetup(controller()).build();
		mvc.perform(get(PATH).secure(true).header(HttpHeaders.AUTHORIZATION, "Bearer " + TOKEN))
				.andExpect(status().isOk()).andExpect(header().string(HttpHeaders.CACHE_CONTROL, "no-store"))
				.andExpect(jsonPath("$.id").value(42)).andExpect(jsonPath("$.status").value("FAILED"))
				.andExpect(jsonPath("$.stopReason").hasJsonPath()).andExpect(jsonPath("$.stopReason").doesNotExist())
				.andExpect(jsonPath("$.failureCode").value("NON_ZERO_EXIT"))
				.andExpect(jsonPath("$.commit").value("abc123")).andExpect(jsonPath("$.trigger").value("GITHUB_PUSH"))
				.andExpect(jsonPath("$.durationMs").value(2500)).andExpect(jsonPath("$.jobs.length()").value(1))
				.andExpect(jsonPath("$.jobs[0].id").value(job.toString()))
				.andExpect(jsonPath("$.jobs[0].stepName").value("build"))
				.andExpect(jsonPath("$.jobs[0].position").value(1))
				.andExpect(jsonPath("$.jobs[0].status").value("FAILED"))
				.andExpect(jsonPath("$.jobs[0].failureCode").value("NON_ZERO_EXIT"))
				.andExpect(jsonPath("$.jobs[0].exitCode").value(1))
				.andExpect(jsonPath("$.jobs[0].command").doesNotHaveJsonPath())
				.andExpect(jsonPath("$.repositoryLocation").doesNotHaveJsonPath());
		verifyNoInteractions(orchestrator);
	}

	@Test
	void requiresNativeTlsAtStartupWhenEnabled() {
		assertThrows(IllegalStateException.class, () ->
				new PipelineRunController(lifecycle, orchestrator, new ServerProperties(), TOKEN, new JobCancellationProperties(KEY)));
	}

	@Test
	void disabledApiHidesMalformedIdsAndBearerSchemeIsCaseInsensitive() throws Exception {
		var disabled = new PipelineRunController(lifecycle, orchestrator, new ServerProperties(), "",
				new JobCancellationProperties(""));
		var mvc = MockMvcBuilders.standaloneSetup(disabled).build();
		mvc.perform(get("/api/v1/pipeline-runs/abc")).andExpect(status().isNotFound());
		mvc.perform(post("/api/v1/pipeline-runs/abc/cancel")).andExpect(status().isNotFound());
		var enabled = MockMvcBuilders.standaloneSetup(controller()).build();
		enabled.perform(get("/api/v1/pipeline-runs/abc").secure(true)
				.header(HttpHeaders.AUTHORIZATION, "bEaReR " + TOKEN)).andExpect(status().isBadRequest());
		enabled.perform(get(PATH).secure(true).header(HttpHeaders.AUTHORIZATION, "bearer " + TOKEN))
				.andExpect(status().isNotFound());
		verify(lifecycle).summary(42);
	}

	private PipelineRunController controller() {
		var server = new ServerProperties();
		var ssl = new Ssl();
		ssl.setEnabled(true);
		server.setSsl(ssl);
		server.setForwardHeadersStrategy(ForwardHeadersStrategy.NONE);
		return new PipelineRunController(lifecycle, orchestrator, server, TOKEN, new JobCancellationProperties(KEY));
	}
}
