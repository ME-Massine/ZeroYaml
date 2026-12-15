package io.zeroyaml.controlplane.execution;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import jakarta.servlet.http.HttpServletRequest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.web.server.autoconfigure.ServerProperties;
import org.springframework.boot.web.server.autoconfigure.ServerProperties.ForwardHeadersStrategy;
import org.springframework.http.CacheControl;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;

import io.zeroyaml.controlplane.domain.job.JobId;

/** Downloads one complete run-scoped opaque bundle. Uses the existing HTTPS log-read token policy. */
@RestController
class JobArtifactReadController {
	static final String PATH = "/api/v1/pipeline-runs/{runId}/jobs/{jobId}/artifacts";
	static final Duration REJECTION_WARNING_INTERVAL = Duration.ofMinutes(1);
	private static final String BEARER_PREFIX = "Bearer ";
	private static final Logger log = LoggerFactory.getLogger(JobArtifactReadController.class);
	private final JobArtifactStore artifacts;
	private final byte[] tokenDigest;
	private final Clock clock;
	private final AtomicLong rejectedSinceWarning = new AtomicLong();
	private final AtomicReference<Instant> nextRejectionWarning = new AtomicReference<>(Instant.MIN);

	@Autowired
	JobArtifactReadController(JobArtifactStore artifacts, JobLogReadProperties properties, ServerProperties server) {
		this(artifacts, properties, server, Clock.systemUTC());
	}

	/**
	 * Accepts an explicit clock so tests can control the rejection warning
	 * interval. The registration package already exposes a {@link Clock} bean, so
	 * a second one is not registered here; that would make injection by type
	 * ambiguous.
	 */
	JobArtifactReadController(JobArtifactStore artifacts, JobLogReadProperties properties, ServerProperties server, Clock clock) {
		if (properties.enabled()) {
			if (server.getSsl() == null || !server.getSsl().isEnabled()) {
				throw new IllegalStateException("Artifact reading requires HTTPS: configure server.ssl with a certificate "
						+ "and private key before setting ZEROYAML_JOB_LOGS_READ_TOKEN");
			}
			// Cloud deployments can default to NATIVE, so an unset strategy is not sufficient.
			if (server.getForwardHeadersStrategy() != ForwardHeadersStrategy.NONE) {
				throw new IllegalStateException("Artifact reading requires server.forward-headers-strategy=NONE; "
						+ "proxies must connect to the Control Plane over HTTPS");
			}
		}
		this.artifacts = Objects.requireNonNull(artifacts);
		this.tokenDigest = properties.enabled() ? sha256(properties.token()) : null;
		this.clock = Objects.requireNonNull(clock);
	}

	@GetMapping(PATH)
	ResponseEntity<org.springframework.core.io.InputStreamResource> read(@PathVariable String jobId, @PathVariable String runId,
			@RequestHeader(name = HttpHeaders.AUTHORIZATION, required = false) String authorization,
			HttpServletRequest request) {
		if (tokenDigest == null) {
			return ResponseEntity.notFound().build();
		}
		// Never redirect a credential-bearing request or rely on caller-supplied proxy headers.
		if (!request.isSecure()) {
			return ResponseEntity.status(HttpStatus.FORBIDDEN).build();
		}
		if (!authorized(authorization)) {
			recordRejection();
			return ResponseEntity.status(HttpStatus.UNAUTHORIZED).header(HttpHeaders.WWW_AUTHENTICATE, "Bearer").build();
		}
		JobId id;
		long run;
		try {
			run = Long.parseLong(runId);
			id = new JobId(UUID.fromString(jobId));
		} catch (IllegalArgumentException exception) {
			return ResponseEntity.badRequest().build();
		}
		JobArtifactStore.OpenedArtifact records;
		try {
			records = artifacts.open(run, id.value());
		} catch (JobArtifactStore.DownloadBusy busy) {
			return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
					.header(HttpHeaders.RETRY_AFTER, "1").build();
		}
		if (records == null) {
			return ResponseEntity.notFound().build();
		}
		log.info("Serving Job artifact for runId={} jobId={}", run, id.value());
		// The committed length lets clients detect a lease expiry or other early
		// close after the response's status and headers have already been sent.
		return ResponseEntity.ok().cacheControl(CacheControl.noStore())
				.contentLength(records.sizeBytes())
				.header(HttpHeaders.CONTENT_TYPE, "application/x-tar")
				.header(HttpHeaders.CONTENT_DISPOSITION, "attachment; filename=artifacts.tar")
				.header("X-Content-Type-Options", "nosniff")
				.body(new org.springframework.core.io.InputStreamResource(records.stream()));
	}

	/**
	 * Counts a rejected read and logs the count when the warning interval has
	 * passed. Only the caller that advances the interval logs, so concurrent
	 * rejections produce one warning; rejections counted after it are reported
	 * by the next one.
	 */
	private void recordRejection() {
		rejectedSinceWarning.incrementAndGet();
		var now = clock.instant();
		var next = nextRejectionWarning.get();
		if (now.isBefore(next) || !nextRejectionWarning.compareAndSet(next, now.plus(REJECTION_WARNING_INTERVAL))) {
			return;
		}
		log.warn("Rejected unauthenticated artifact downloads: {} since the previous warning", rejectedSinceWarning.getAndSet(0));
	}

	private boolean authorized(String authorization) {
		// Authentication schemes are case-insensitive (RFC 7235, section 2.1); the token is not.
		if (authorization == null || !authorization.regionMatches(true, 0, BEARER_PREFIX, 0, BEARER_PREFIX.length())) {
			return false;
		}
		return MessageDigest.isEqual(tokenDigest, sha256(authorization.substring(BEARER_PREFIX.length())));
	}

	private static byte[] sha256(String value) {
		try {
			return MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8));
		} catch (NoSuchAlgorithmException exception) {
			throw new IllegalStateException("SHA-256 is required by every Java platform", exception);
		}
	}

}
