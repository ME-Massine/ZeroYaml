package io.zeroyaml.controlplane.orchestration;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;

import jakarta.servlet.http.HttpServletRequest;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.web.server.autoconfigure.ServerProperties;
import org.springframework.boot.web.server.autoconfigure.ServerProperties.ForwardHeadersStrategy;
import org.springframework.http.CacheControl;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;

import io.zeroyaml.controlplane.domain.pipeline.PipelineStatus;
import io.zeroyaml.controlplane.runner.JobCancellationProperties;
import io.zeroyaml.controlplane.orchestration.PipelineRunLifecycle.CancelResult;
import io.zeroyaml.controlplane.orchestration.PipelineRunStore.StopReason;

/** Operator access to a run's outcome and idempotent cancellation over native HTTPS. */
@RestController
class PipelineRunController {

	private static final String PATH = "/api/v1/pipeline-runs/{id}";
	private static final String BEARER = "Bearer ";

	private final PipelineRunLifecycle lifecycle;
	private final PipelineOrchestrator orchestrator;
	private final byte[] tokenDigest;

	PipelineRunController(PipelineRunLifecycle lifecycle, PipelineOrchestrator orchestrator, ServerProperties server,
			@Value("${ZEROYAML_PIPELINE_OPERATOR_TOKEN:}") String token,
			JobCancellationProperties cancellation) {
		var cancellationKey = cancellation.key();
		this.lifecycle = lifecycle;
		this.orchestrator = orchestrator;
		this.tokenDigest = token.isEmpty() ? null : digest(token);
		if (tokenDigest != null && (token.getBytes(StandardCharsets.UTF_8).length < 32
				|| cancellationKey.isEmpty() || token.equals(cancellationKey))) {
			throw new IllegalStateException("Configure distinct ZEROYAML_PIPELINE_OPERATOR_TOKEN and "
					+ "ZEROYAML_JOB_CANCELLATION_KEY values of at least 32 bytes");
		}
		if (tokenDigest != null && (server.getSsl() == null || !server.getSsl().isEnabled()
				|| server.getForwardHeadersStrategy() != ForwardHeadersStrategy.NONE)) {
			throw new IllegalStateException("Pipeline operator access requires native HTTPS and "
					+ "server.forward-headers-strategy=NONE");
		}
	}

	@GetMapping(PATH)
	ResponseEntity<PipelineRunSummary> read(@PathVariable String id, HttpServletRequest request,
			@RequestHeader(name = HttpHeaders.AUTHORIZATION, required = false) String authorization) {
		ResponseEntity<PipelineRunSummary> denied = denied(request, authorization);
		if (denied != null) {
			return denied;
		}
		var parsed = parseId(id);
		if (parsed == null) {
			return ResponseEntity.badRequest().build();
		}
		return lifecycle.summary(parsed).map(run -> ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(run))
				.orElseGet(() -> ResponseEntity.notFound().build());
	}

	@PostMapping(PATH + "/cancel")
	ResponseEntity<RunView> cancel(@PathVariable String id, HttpServletRequest request,
			@RequestHeader(name = HttpHeaders.AUTHORIZATION, required = false) String authorization) {
		ResponseEntity<RunView> denied = denied(request, authorization);
		if (denied != null) {
			return denied;
		}
		var parsed = parseId(id);
		if (parsed == null) { return ResponseEntity.badRequest().build(); }
		var result = lifecycle.cancel(parsed);
		if (result.isEmpty()) {
			return ResponseEntity.notFound().build();
		}
		if (result.get() == CancelResult.STOPPING) {
			lifecycle.find(parsed).ifPresent(run -> orchestrator.reconcileRun(run.pipeline(), run.source()));
			return view(parsed, HttpStatus.ACCEPTED);
		}
		return view(parsed, HttpStatus.OK);
	}

	private static Long parseId(String id) {
		try { return Long.valueOf(id); }
		catch (NumberFormatException exception) { return null; }
	}

	private ResponseEntity<RunView> view(long id, HttpStatus status) {
		return lifecycle.find(id).map(run -> ResponseEntity.status(status).cacheControl(CacheControl.noStore())
				.body(new RunView(run.id(), run.status(), run.stopReason(), run.failureCode())))
				.orElseGet(() -> ResponseEntity.notFound().build());
	}

	private <T> ResponseEntity<T> denied(HttpServletRequest request, String authorization) {
		if (tokenDigest == null) {
			return ResponseEntity.notFound().build();
		}
		if (!request.isSecure()) {
			return ResponseEntity.status(HttpStatus.FORBIDDEN).build();
		}
		if (authorization == null || !authorization.regionMatches(true, 0, BEARER, 0, BEARER.length())
				|| !MessageDigest.isEqual(tokenDigest, digest(authorization.substring(BEARER.length())))) {
			return ResponseEntity.status(HttpStatus.UNAUTHORIZED).header(HttpHeaders.WWW_AUTHENTICATE, "Bearer").build();
		}
		return null;
	}

	private static byte[] digest(String value) {
		try {
			return MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8));
		} catch (NoSuchAlgorithmException exception) {
			throw new IllegalStateException("SHA-256 is unavailable", exception);
		}
	}

	record RunView(long id, PipelineStatus status, StopReason stopReason, String failureCode) { }
}
