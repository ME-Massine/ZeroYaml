package io.zeroyaml.controlplane.github.repository;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import io.zeroyaml.controlplane.domain.repository.RepositoryIdentity;
import io.zeroyaml.controlplane.github.repository.GitHubChecksClient.PublicationException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

class GitHubChecksClientTest {

	private static final RepositoryIdentity REPOSITORY = RepositoryIdentity.github("acme", "checks");
	private static final String REVISION = "a".repeat(40);
	private static final UUID ID = UUID.fromString("2cf32101-6fdc-4f2d-8152-f17a18808be0");
	private static final String URL = "https://ci.example.test";

	@TempDir Path directory;

	@Test
	void looksUpAnExistingCheckAfterAnAmbiguousCreateAndReadsTheRotatedToken() throws Exception {
		var json = JsonMapper.builder().build();
		var requests = new CopyOnWriteArrayList<Request>();
		var external = new AtomicReference<String>();
		var server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
		server.createContext("/", exchange -> {
			try (exchange) {
				var bytes = exchange.getRequestBody().readAllBytes();
				var method = exchange.getRequestMethod();
				var body = bytes.length == 0 ? null : json.readTree(bytes);
				requests.add(new Request(method, exchange.getRequestURI().getRawPath(), exchange.getRequestURI().getRawQuery(),
						exchange.getRequestHeaders().getFirst("Authorization"), body));
				switch (method) {
					case "GET" -> respond(exchange, 200, external.get() == null ? "{\"check_runs\":[]}"
							: json.writeValueAsString(Map.of("check_runs", List.of(Map.of("id", 445, "external_id", external.get())))));
					case "POST" -> {
						external.set(body.path("external_id").asString());
						// Persist the remote object, then lose the response before the caller can store its ID.
						exchange.sendResponseHeaders(503, -1);
					}
					case "PATCH" -> respond(exchange, 200, "{\"id\":445}");
				}
			}
		});
		server.start();
		var properties = new GitHubRepositoryProperties();
		properties.setApiBaseUrl("http://localhost:" + server.getAddress().getPort());
		var token = Files.writeString(directory.resolve("app-token"), "test-installation-token");
		var client = new GitHubChecksClient(properties, json, token.toString(), 17, URL);

		try {
			assertThrows(PublicationException.class, () -> client.findOrCreate(REPOSITORY, REVISION, ID, "Pending"));
			Files.writeString(token, "test-renewed-installation-token");
			assertEquals(445, client.findOrCreate(REPOSITORY, REVISION, ID, "Pending"));
			client.update(REPOSITORY, 445, Map.of("status", "completed", "conclusion", "success"));
		} finally {
			client.close();
			server.stop(0);
		}

		assertEquals(List.of("GET", "POST", "GET", "PATCH"), requests.stream().map(Request::method).toList());
		assertEquals("/repos/acme/checks/commits/" + REVISION + "/check-runs", requests.getFirst().path());
		assertTrue(requests.getFirst().query().contains("filter=all&check_name=ZeroYAML&app_id=17"));
		assertEquals("queued", requests.get(1).body().path("status").asString());
		assertEquals(REVISION, requests.get(1).body().path("head_sha").asString());
		assertEquals("zeroyaml:" + ID, external.get());
		assertEquals("Bearer test-renewed-installation-token", requests.get(2).authorization());
		assertEquals("/repos/acme/checks/check-runs/445", requests.getLast().path());
		assertEquals("success", requests.getLast().body().path("conclusion").asString());
	}

	@Test
	void requiresHttpsDetailsAndAWellFormedCredentialAtStartup() throws IOException {
		var token = Files.writeString(directory.resolve("invalid"), "test\ninvalid");
		var properties = new GitHubRepositoryProperties();
		var json = JsonMapper.builder().build();
		assertThrows(IllegalStateException.class,
				() -> new GitHubChecksClient(properties, json, token.toString(), 17, "http://ci.example.test"));
		assertThrows(PublicationException.class,
				() -> new GitHubChecksClient(properties, json, token.toString(), 17, URL));
	}

	private static void respond(HttpExchange exchange, int status, String response) throws IOException {
		var bytes = response.getBytes(StandardCharsets.UTF_8);
		exchange.sendResponseHeaders(status, bytes.length);
		exchange.getResponseBody().write(bytes);
	}

	private record Request(String method, String path, String query, String authorization, JsonNode body) { }
}
