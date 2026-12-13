package io.zeroyaml.controlplane.github.repository;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import jakarta.annotation.PreDestroy;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import io.zeroyaml.controlplane.domain.repository.RepositoryIdentity;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** Writes check runs using a rotated GitHub App installation token. */
@Component
public class GitHubChecksClient {

	private static final String CHECK_NAME = "ZeroYAML";
	private static final int PAGE_SIZE = 30;
	private static final int MAX_PAGES = 10;
	private static final int MAX_TOKEN_BYTES = 4096;
	private static final int MAX_RESPONSE_BYTES = 2 * 1024 * 1024;

	private final String apiBase;
	private final Duration timeout;
	private final HttpClient http;
	private final JsonMapper json;
	private final Path tokenFile;
	private final long appId;
	private final String detailsBase;

	GitHubChecksClient(GitHubRepositoryProperties repositoryProperties, JsonMapper json,
			@Value("${ZEROYAML_GITHUB_CHECKS_TOKEN_FILE:}") String tokenFile,
			@Value("${ZEROYAML_GITHUB_CHECKS_APP_ID:0}") long appId,
			@Value("${ZEROYAML_GITHUB_CHECKS_DETAILS_BASE_URL:}") String detailsBase) {
		this.json = json;
		this.appId = appId;
		this.apiBase = repositoryProperties.getApiBaseUrl().replaceAll("/+$", "");
		this.timeout = repositoryProperties.getApiTimeout();
		this.tokenFile = tokenFile.isBlank() ? null : Path.of(tokenFile);
		this.detailsBase = detailsBase.replaceAll("/+$", "");
		if (enabled() || appId != 0 || !detailsBase.isBlank()) {
			URI details;
			try {
				details = URI.create(detailsBase);
			} catch (IllegalArgumentException ex) {
				throw invalidConfiguration();
			}
			if (!enabled() || appId <= 0 || !"https".equalsIgnoreCase(details.getScheme())
					|| details.getHost() == null || details.getRawUserInfo() != null
					|| details.getRawQuery() != null || details.getRawFragment() != null) {
				throw invalidConfiguration();
			}
			token();
		}
		http = HttpClient.newBuilder().connectTimeout(timeout).followRedirects(HttpClient.Redirect.NEVER).build();
	}

	/** Check publication is opt-in. */
	public boolean enabled() {
		return tokenFile != null;
	}

	/** Uses the configured HTTPS host for protected run and log endpoints. */
	public String detailsUrl(String path) {
		return detailsBase + path;
	}

	/** Recovers an earlier create before submitting a new check to GitHub. */
	public long findOrCreate(RepositoryIdentity repository, String revision, UUID identity, String pendingSummary) {
		var externalId = "zeroyaml:" + identity;
		var deadline = System.nanoTime() + timeout.toNanos();
		var repo = repositoryUrl(repository);
		var list = repo + "/commits/" + revision + "/check-runs?filter=all&check_name=" + CHECK_NAME
				+ "&app_id=" + appId + "&per_page=" + PAGE_SIZE + "&page=";
		for (int page = 1; page <= MAX_PAGES; page++) {
			var response = send("GET", list + page, Map.of(), 200, deadline);
			var checks = response.path("check_runs");
			if (!checks.isArray()) {
				throw new PublicationException("GitHub did not return a check run list");
			}
			for (var check : checks) {
				if (externalId.equals(check.path("external_id").asString(""))) {
					return checkId(check);
				}
			}
			if (checks.size() < PAGE_SIZE) {
				var body = Map.of("name", CHECK_NAME, "head_sha", revision, "external_id", externalId,
						"status", "queued", "output", Map.of("title", "Pipeline pending", "summary", pendingSummary));
				return checkId(send("POST", repo + "/check-runs", body, 201, deadline));
			}
		}
		throw new PublicationException("GitHub check run search exceeded its page limit");
	}

	/** Updates the same remote check as the durable pipeline progresses. */
	public void update(RepositoryIdentity repository, long id, Map<String, ?> body) {
		send("PATCH", repositoryUrl(repository) + "/check-runs/" + id, body, 200,
				System.nanoTime() + timeout.toNanos());
	}

	private String repositoryUrl(RepositoryIdentity repository) {
		return apiBase + "/repos/" + repository.fullName();
	}

	private static long checkId(JsonNode check) {
		var id = check.path("id").asLong(0);
		if (id <= 0) {
			throw new PublicationException("GitHub returned an invalid check run ID");
		}
		return id;
	}

	private JsonNode send(String method, String url, Map<String, ?> body, int expected, long deadline) {
		var remaining = Duration.ofNanos(deadline - System.nanoTime());
		if (remaining.isNegative() || remaining.isZero()) {
			throw new PublicationException("GitHub check request timed out");
		}
		var request = HttpRequest.newBuilder(URI.create(url)).timeout(remaining)
				.header("Authorization", "Bearer " + token())
				.header("Accept", "application/vnd.github+json")
				.header("X-GitHub-Api-Version", GitHubRepositorySource.API_VERSION)
				.header("User-Agent", "zeroyaml-control-plane");
		if (method.equals("GET")) {
			request.GET();
		} else {
			request.header("Content-Type", "application/json")
					.method(method, HttpRequest.BodyPublishers.ofByteArray(json.writeValueAsBytes(body)));
		}
		var exchange = http.sendAsync(request.build(), info -> new GitHubRepositorySource.LimitedBodySubscriber(MAX_RESPONSE_BYTES));
		try {
			var response = exchange.get(remaining.toNanos(), TimeUnit.NANOSECONDS);
			if (response.statusCode() != expected) {
				throw new PublicationException("GitHub check request returned HTTP " + response.statusCode(),
						retrySeconds(response.headers().firstValue("Retry-After").orElse(""),
								response.headers().firstValue("X-RateLimit-Reset").orElse(""),
								response.headers().firstValue("X-RateLimit-Remaining").orElse("")));
			}
			return method.equals("PATCH") ? null : json.readTree(response.body());
		} catch (InterruptedException ex) {
			exchange.cancel(true);
			Thread.currentThread().interrupt();
			throw new PublicationException("GitHub check request was interrupted");
		} catch (TimeoutException ex) {
			exchange.cancel(true);
			throw new PublicationException("GitHub check request timed out");
		} catch (ExecutionException | JacksonException ex) {
			throw new PublicationException("GitHub check response could not be read");
		}
	}

	private static long retrySeconds(String retryAfter, String reset, String remaining) {
		try {
			var seconds = retryAfter.isEmpty() ? 60 : Long.parseLong(retryAfter);
			if ("0".equals(remaining) && !reset.isEmpty()) {
				seconds = Math.max(seconds, Math.subtractExact(Long.parseLong(reset), Instant.now().getEpochSecond()));
			}
			return Math.clamp(seconds, 60, 86_400);
		} catch (NumberFormatException | ArithmeticException ex) {
			return 60;
		}
	}

	private String token() {
		try (var input = Files.newInputStream(tokenFile)) {
			var value = input.readNBytes(MAX_TOKEN_BYTES + 1);
			var token = new String(value, StandardCharsets.US_ASCII).strip();
			if (value.length <= MAX_TOKEN_BYTES && token.matches("[A-Za-z0-9._~-]+")) {
				return token;
			}
		} catch (IOException ex) {
			throw new PublicationException("Unable to read the GitHub Checks installation token file");
		}
		throw new PublicationException("The GitHub Checks installation token file must contain a bearer token");
	}

	private static IllegalStateException invalidConfiguration() {
		return new IllegalStateException("Configure ZEROYAML_GITHUB_CHECKS_TOKEN_FILE, a positive "
				+ "ZEROYAML_GITHUB_CHECKS_APP_ID, and an HTTPS ZEROYAML_GITHUB_CHECKS_DETAILS_BASE_URL without credentials, query, or fragment");
	}

	@PreDestroy
	void close() {
		http.shutdownNow();
	}

	/** A sanitized API or credential failure with a retry delay. */
	public static final class PublicationException extends RuntimeException {
		private final long retrySeconds;

		PublicationException(String message) {
			this(message, 60);
		}

		PublicationException(String message, long retrySeconds) {
			super(message);
			this.retrySeconds = retrySeconds;
		}

		public long retrySeconds() {
			return retrySeconds;
		}
	}
}
