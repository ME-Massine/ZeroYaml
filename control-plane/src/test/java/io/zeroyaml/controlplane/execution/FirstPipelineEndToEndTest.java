package io.zeroyaml.controlplane.execution;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.regex.Pattern;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import java.security.cert.CertificateFactory;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

import com.sun.net.httpserver.HttpServer;
import io.zeroyaml.controlplane.ControlPlaneApplication;
import io.zeroyaml.controlplane.domain.job.JobId;
import io.zeroyaml.controlplane.registration.RunnerRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.server.servlet.context.ServletWebServerApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tools.jackson.databind.json.JsonMapper;

/** Exercises the signed push through a real Runner, Docker, logs, and PostgreSQL. */
@EnabledIfEnvironmentVariable(named = "ZEROYAML_E2E_TESTS", matches = "1")
class FirstPipelineEndToEndTest {

	private static final String CANCELLATION_KEY = "fixture-cancellation-key-32-bytes-only";
	private static final String OPERATOR_TOKEN = "fixture-operator-token-32-bytes-only";

	private static final String SECRET = "fixture-webhook-secret-only";

	private static final String KEYSTORE_PASSWORD = "fixture-password";

	private static final String RUNNER_ID = "e2e-runner";

	private static final Pattern EXECUTION_START = Pattern.compile(
			"(?m)^.* msg=\"job execution starting\" execution_id=([0-9a-f]{12})$");

	private static final String INSERT_CONNECTION = """
			INSERT INTO repository_connection (
				provider, owner, name, default_branch, webhook_secret_reference,
				status, connected_at, status_changed_at)
			VALUES ('GITHUB', 'fixture', ?, 'main', 'E2E_SECRET', 'ACTIVE', now(), now())
			""";

	private static final String SELECT_JOBS = """
			SELECT id, step_name, status, runner_id, failure_code, failure_message,
				exit_code, queued_at, started_at, completed_at
			FROM job
			WHERE revision = ?
			ORDER BY step_position
			""";

	private static final String TREE_RESPONSE = """
			{"truncated":false,"tree":[{"type":"blob","path":"pom.xml"},{"type":"blob","path":"mvnw"}]}
			""";

	@Test
	void signedPushRunsSuccessfulAndFailingPipelines(@TempDir Path directory) throws Exception {
		var sources = Files.createDirectories(directory.resolve("sources"));
		var success = repository(sources, "success", false);
		var failure = repository(sources, "failure", true);
		var serverIdentity = identity(directory, "server", "dns:localhost", "serverAuth");
		var runnerIdentity = identity(directory, "runner", "uri:urn:zeroyaml:runner:" + RUNNER_ID, "clientAuth");
		var ports = new Ports(freePort(), freePort(), freePort());
		var runnerOutput = directory.resolve("runner.log");
		var fixtureApi = startFixtureApi(List.of(
				"/repos/fixture/success/git/trees/" + success,
				"/repos/fixture/failure/git/trees/" + failure));
		try (var postgres = new PostgreSQLContainer("postgres:16-alpine")) {
			postgres.start();
			try (var context = startControlPlane(postgres, fixtureApi, sources, ports, serverIdentity, runnerIdentity)) {
				var runner = startRunner(directory, sources, ports, serverIdentity, runnerIdentity, runnerOutput);
				try (var cleanup = new RunnerCleanup(runner, directory, runnerOutput)) {
					var registry = context.getBean(RunnerRegistry.class);
					await("Runner registration", Duration.ofSeconds(60),
							() -> !registry.availableRunners().isEmpty(), runnerOutput);
					await("Runner gRPC listener", Duration.ofSeconds(30),
							() -> listening(ports.runner()), runnerOutput);
					var webhookPort = ((ServletWebServerApplicationContext) context).getWebServer().getPort();
					var jdbc = context.getBean(JdbcTemplate.class);
					var logs = context.getBean(JobLogStore.class);
					for (var name : List.of("success", "failure")) {
						jdbc.update(INSERT_CONNECTION, name);
					}
					verifyScenario(webhookPort, jdbc, logs, success, "success", runnerOutput);
					verifyScenario(webhookPort, jdbc, logs, failure, "failure", runnerOutput);
				}
			}
		} finally {
			fixtureApi.stop(0);
		}
	}

	@Test
	void operatorCancellationStopsDockerAndPersistsCancelledRun(@TempDir Path directory) throws Exception {
		var sources = Files.createDirectories(directory.resolve("sources"));
		var revision = repository(sources, "cancel", "#!/bin/sh\necho cancellation-fixture-started\nexec sleep 300\n");
		var serverIdentity = identity(directory, "server", "dns:localhost", "serverAuth");
		var runnerIdentity = identity(directory, "runner", "uri:urn:zeroyaml:runner:" + RUNNER_ID, "clientAuth");
		var ports = new Ports(freePort(), freePort(), freePort());
		var output = directory.resolve("runner.log");
		var api = startFixtureApi(List.of("/repos/fixture/cancel/git/trees/" + revision));
		var trust = KeyStore.getInstance(KeyStore.getDefaultType());
		trust.load(null, null);
		try (var certificate = Files.newInputStream(serverIdentity.certificate())) {
			trust.setCertificateEntry("fixture", CertificateFactory.getInstance("X.509").generateCertificate(certificate));
		}
		var factory = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
		factory.init(trust);
		var tls = SSLContext.getInstance("TLS");
		tls.init(null, factory.getTrustManagers(), null);
		try (var postgres = new PostgreSQLContainer("postgres:16-alpine")) {
			postgres.start();
			try (var context = startControlPlane(postgres, api, sources, ports, serverIdentity, runnerIdentity,
					"--server.ssl.enabled=true", "--server.ssl.certificate=" + serverIdentity.certificate(),
					"--server.ssl.certificate-private-key=" + serverIdentity.key(),
					"--server.forward-headers-strategy=NONE", "--ZEROYAML_PIPELINE_OPERATOR_TOKEN=" + OPERATOR_TOKEN,
					"--ZEROYAML_JOB_CANCELLATION_KEY=" + CANCELLATION_KEY);
				 var http = HttpClient.newBuilder().sslContext(tls).connectTimeout(Duration.ofSeconds(10)).build()) {
				var process = startRunner(directory, sources, ports, serverIdentity, runnerIdentity, output);
				try (var cleanup = new RunnerCleanup(process, directory, output)) {
					await("Runner registration", Duration.ofSeconds(60),
							() -> !context.getBean(RunnerRegistry.class).availableRunners().isEmpty(), output);
					await("Runner listener", Duration.ofSeconds(30), () -> listening(ports.runner()), output);
					var jdbc = context.getBean(JdbcTemplate.class);
					jdbc.update(INSERT_CONNECTION, "cancel");
					var port = ((ServletWebServerApplicationContext) context).getWebServer().getPort();
					var base = "https://localhost:" + port;
					sendSignedPush(http, base, revision, "cancel");
					await("Docker job running", Duration.ofSeconds(60), () -> {
						try {
							var ids = executionIds(Files.readString(output));
								return ids.size() == 1 &&
									!command(directory, null, "docker", "ps", "--quiet", "--filter", "name=zeroyaml-" + ids.getFirst() + "-job").isBlank() &&
									jdbc.queryForObject("SELECT count(*) FROM job WHERE status = 'RUNNING'", Integer.class) == 1;
						} catch (Exception exception) { throw new IllegalStateException(exception); }
					}, output);
					var run = jdbc.queryForObject("SELECT id FROM pipeline_run", Long.class);
					var endpoint = base + "/api/v1/pipeline-runs/" + run;
					var request = HttpRequest.newBuilder(URI.create(endpoint + "/cancel"))
							.timeout(Duration.ofSeconds(10)).header("Authorization", "Bearer " + OPERATOR_TOKEN)
							.POST(HttpRequest.BodyPublishers.noBody()).build();
					assertEquals(202, http.send(request, HttpResponse.BodyHandlers.ofString()).statusCode());
					await("persisted cancelled run", Duration.ofSeconds(60), () -> "CANCELLED".equals(
							jdbc.queryForObject("SELECT status FROM pipeline_run WHERE id = ?", String.class, run)), output);
					assertEquals(List.of("FAILED", "CANCELLED"), jdbc.queryForList(
							"SELECT status FROM job ORDER BY step_position", String.class));
					assertEquals("CANCELLED", jdbc.queryForObject("SELECT failure_code FROM job WHERE step_name = 'build'", String.class));
					assertEquals(0, jdbc.queryForObject("SELECT dispatch_attempts FROM job WHERE step_name = 'test'", Integer.class));
					var ids = executionIds(Files.readString(output));
					assertEquals(1, ids.size());
					for (var id : ids) {
						var filter = "label=io.zeroyaml.execution-id=" + id;
						assertTrue(command(directory, null, "docker", "ps", "--all", "--quiet", "--filter", filter).isBlank());
						assertTrue(command(directory, null, "docker", "volume", "ls", "--quiet", "--filter", filter).isBlank());
					}
					var read = HttpRequest.newBuilder(URI.create(endpoint)).timeout(Duration.ofSeconds(10))
							.header("Authorization", "Bearer " + OPERATOR_TOKEN).build();
					var response = http.send(read, HttpResponse.BodyHandlers.ofString());
					assertEquals(200, response.statusCode());
					var summary = context.getBean(JsonMapper.class).readTree(response.body());
					assertEquals("CANCELLED", summary.get("status").asText());
					assertEquals("USER_CANCELLED", summary.get("failureCode").asText());
					assertEquals(revision, summary.get("commit").asText());
					assertEquals("GITHUB_PUSH", summary.get("trigger").asText());
					assertEquals(2, summary.get("jobs").size());
				}
			}
		} finally { api.stop(0); }
	}

	@Test
	void cleanupRemovesOnlyRecordedExecutionResources(@TempDir Path directory) throws Exception {
		var id = UUID.randomUUID().toString().replace("-", "").substring(0, 12);
		var otherId = UUID.randomUUID().toString().replace("-", "").substring(0, 12);
		var label = "io.zeroyaml.execution-id=" + id;
		var otherLabel = "io.zeroyaml.execution-id=" + otherId;
		var volume = "zeroyaml-" + id + "-workspace";
		var otherVolume = "zeroyaml-" + otherId + "-workspace";
		var container = "zeroyaml-" + id + "-job";
		try {
			command(directory, null, "docker", "volume", "create", "--label", label, volume);
			command(directory, null, "docker", "volume", "create", "--label", otherLabel, otherVolume);
			command(directory, null, "docker", "create", "--name", container, "--label", label,
					"--mount", "type=volume,source=" + volume + ",target=/workspace", "alpine:3.22", "sleep", "300");
			command(directory, null, "docker", "start", container);
			cleanupResources(directory, List.of(id));
			assertTrue(command(directory, null, "docker", "ps", "--all", "--quiet", "--filter", "label=" + label).isBlank());
			assertTrue(command(directory, null, "docker", "volume", "ls", "--quiet", "--filter", "label=" + label).isBlank());
			assertEquals(otherVolume, command(directory, null, "docker", "volume", "ls", "--quiet", "--filter",
					"label=" + otherLabel).trim());
		} finally {
			cleanupResources(directory, List.of(id, otherId));
		}
	}

	/** Serves only the Git Trees responses for the two fixture revisions, so the test never contacts GitHub. */
	private static HttpServer startFixtureApi(List<String> treePaths) throws IOException {
		var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
		server.createContext("/repos/fixture/", exchange -> {
			if (!treePaths.contains(exchange.getRequestURI().getPath())) {
				exchange.sendResponseHeaders(404, -1);
				exchange.close();
				return;
			}
			var body = TREE_RESPONSE.strip().getBytes(StandardCharsets.UTF_8);
			exchange.sendResponseHeaders(200, body.length);
			try (var response = exchange.getResponseBody()) {
				response.write(body);
			}
		});
		server.start();
		return server;
	}

	private static ConfigurableApplicationContext startControlPlane(PostgreSQLContainer postgres, HttpServer fixtureApi,
			Path sources, Ports ports, Identity serverIdentity, Identity runnerIdentity, String... extra) {
		var args = new ArrayList<>(List.of(
				"--server.port=0",
				"--zeroyaml.registration.port=" + ports.registration(),
				"--zeroyaml.runner.host=127.0.0.1",
				"--zeroyaml.runner.port=" + ports.runner(),
				"--spring.datasource.url=" + postgres.getJdbcUrl(),
				"--spring.datasource.username=" + postgres.getUsername(),
				"--spring.datasource.password=" + postgres.getPassword(),
				"--zeroyaml.github.webhook.secret=" + SECRET,
				"--zeroyaml.github.repository.api-base-url=http://127.0.0.1:" + fixtureApi.getAddress().getPort(),
				"--zeroyaml.github.repository.api-token=",
				"--zeroyaml.github.repository.location-template=" + sources.toUri() + "{owner}/{name}",
				"--zeroyaml.events.job-lifecycle.enabled=false",
				"--zeroyaml.job-logs.read.token=",
				"--zeroyaml.job-logs.port=" + ports.logs(),
				"--zeroyaml.job-logs.certificate=" + serverIdentity.certificate(),
				"--zeroyaml.job-logs.private-key=" + serverIdentity.key(),
				"--zeroyaml.job-logs.client-ca=" + runnerIdentity.certificate()));
		args.addAll(List.of(extra));
		return new SpringApplicationBuilder(ControlPlaneApplication.class).run(args.toArray(String[]::new));
	}

	private static Process startRunner(Path directory, Path sources, Ports ports, Identity serverIdentity,
			Identity runnerIdentity, Path runnerOutput) throws Exception {
		var runnerDirectory = Path.of("..", "runner").toAbsolutePath().normalize();
		var executable = directory.resolve(isWindows() ? "runner.exe" : "runner");
		command(runnerDirectory, null, "go", "build", "-o", executable.toString(), "./cmd/runner");
		var builder = new ProcessBuilder(executable.toString())
				.directory(runnerDirectory.toFile())
				.redirectErrorStream(true)
				.redirectOutput(runnerOutput.toFile());
		// Developer ZEROYAML_* settings must not leak into the Runner under test.
		builder.environment().keySet().removeIf(key -> key.toUpperCase(Locale.ROOT).startsWith("ZEROYAML_"));
		builder.environment().put("ZEROYAML_JOB_CANCELLATION_KEY", CANCELLATION_KEY);
		builder.environment().putAll(Map.of(
				"ZEROYAML_RUNNER_ID", RUNNER_ID,
				"ZEROYAML_RUNNER_GRPC_ADDRESS", "127.0.0.1:" + ports.runner(),
				"ZEROYAML_CONTROLPLANE_ADDRESS", "127.0.0.1:" + ports.registration(),
				"ZEROYAML_RUNNER_LOCAL_SOURCE_ROOT", sources.toString(),
				"ZEROYAML_RUNNER_JOB_IMAGE", "alpine:3.22",
				"ZEROYAML_JOB_LOGS_ADDRESS", "localhost:" + ports.logs(),
				"ZEROYAML_JOB_LOGS_CERTIFICATE", runnerIdentity.certificate().toString(),
				"ZEROYAML_JOB_LOGS_PRIVATE_KEY", runnerIdentity.key().toString(),
				"ZEROYAML_JOB_LOGS_CA", serverIdentity.certificate().toString()));
		return builder.start();
	}

	private static void stop(Process process) throws InterruptedException {
		var children = new ArrayList<>(process.descendants().toList());
		process.destroy();
		if (!process.waitFor(15, TimeUnit.SECONDS)) {
			children.addAll(process.descendants().toList());
			process.destroyForcibly();
			if (!process.waitFor(5, TimeUnit.SECONDS)) {
				throw new IllegalStateException("Runner did not stop before cleanup");
			}
		}
		for (var child : children) {
			if (child.isAlive()) {
				child.destroyForcibly();
				try {
					child.onExit().get(5, TimeUnit.SECONDS);
				} catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException ex) {
					throw new IllegalStateException("Runner child did not stop before cleanup", ex);
				}
			}
		}
	}

	static List<String> executionIds(String output) {
		return EXECUTION_START.matcher(output).results().map(match -> match.group(1)).distinct().toList();
	}

	private record RunnerCleanup(Process runner, Path directory, Path output) implements AutoCloseable {
		@Override
		public void close() throws Exception {
			stop(runner);
			cleanupResources(directory, executionIds(Files.readString(output)));
		}
	}

	private static void cleanupResources(Path directory, List<String> executionIds) throws Exception {
		for (var id : executionIds) {
			var filter = "label=io.zeroyaml.execution-id=" + id;
			var containers = command(directory, null, "docker", "ps", "--all", "--quiet", "--filter", filter);
			for (var container : containers.lines().filter(line -> !line.isBlank()).toList()) {
				command(directory, null, "docker", "rm", "--force", "--volumes", container);
			}
			var volumes = command(directory, null, "docker", "volume", "ls", "--quiet", "--filter", filter);
			for (var volume : volumes.lines().filter(line -> !line.isBlank()).toList()) {
				command(directory, null, "docker", "volume", "rm", "--force", volume);
			}
		}
	}

	private static void verifyScenario(int port, JdbcTemplate jdbc, JobLogStore logs, String revision, String name,
			Path runnerOutput) throws Exception {
		sendSignedPush(port, revision, name);
		await("pipeline terminal states for " + name, Duration.ofMinutes(3), () -> {
			var states = jdbc.queryForList(
					"SELECT status FROM job WHERE revision = ? ORDER BY step_position", String.class, revision);
			return states.size() == 2
					&& states.stream().allMatch(state -> List.of("SUCCEEDED", "FAILED", "CANCELLED", "SKIPPED").contains(state));
		}, runnerOutput);
		var rows = jdbc.queryForList(SELECT_JOBS, revision);
		var context = diagnostics(rows, runnerOutput);
		assertEquals(List.of("build", "test"), rows.stream().map(row -> row.get("step_name")).toList(), context);
		assertEquals("SUCCEEDED", rows.get(0).get("status"), "build boundary: " + context);
		var expectedTestStatus = name.equals("success") ? "SUCCEEDED" : "FAILED";
		assertEquals(expectedTestStatus, rows.get(1).get("status"), "test boundary: " + context);
		for (var row : rows) {
			var rowContext = diagnostics(List.of(row), runnerOutput);
			assertEquals(RUNNER_ID, row.get("runner_id"), rowContext);
			assertTrue(row.get("queued_at") != null
					&& row.get("started_at") != null
					&& row.get("completed_at") != null, "lifecycle timestamps: " + rowContext);
			var records = logs.snapshot(new JobId((UUID) row.get("id")));
			assertTrue(records.stream().anyMatch(JobLogRecord::endOfOutput),
					"missing final log marker: " + rowContext);
			assertTrue(records.stream()
					.filter(JobLogRecord::endOfOutput)
					.noneMatch(record -> record.truncated() || record.incomplete()),
					"incomplete Job output: " + rowContext);
			var expected = row.get("step_name").equals("build")
					? "fixture---batch-mode -DskipTests package"
					: "fixture---batch-mode test";
			assertTrue(records.stream().anyMatch(record -> record.stream() == JobLogRecord.Stream.STDOUT
					&& new String(record.content(), StandardCharsets.UTF_8).contains(expected)),
					"missing Job output: " + rowContext);
		}
		if (name.equals("failure")) {
			assertEquals("NON_ZERO_EXIT", rows.get(1).get("failure_code"), context);
			assertEquals(7, rows.get(1).get("exit_code"), context);
			assertFalse(((String) rows.get(1).get("failure_message")).isBlank(), context);
		}
	}

	private static void sendSignedPush(int port, String revision, String name) throws Exception {
		try (var http = HttpClient.newHttpClient()) {
			sendSignedPush(http, "http://127.0.0.1:" + port, revision, name);
		}
	}

	private static void sendSignedPush(HttpClient http, String base, String revision, String name) throws Exception {
		var payload = ("{\"ref\":\"refs/heads/main\",\"deleted\":false,\"after\":\"" + revision
				+ "\",\"repository\":{\"owner\":{\"login\":\"fixture\"},\"name\":\"" + name
				+ "\"},\"head_commit\":{\"timestamp\":\"2026-01-01T00:00:00Z\"}}").getBytes(StandardCharsets.UTF_8);
		var mac = Mac.getInstance("HmacSHA256");
		mac.init(new SecretKeySpec(SECRET.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
		var signature = "sha256=" + HexFormat.of().formatHex(mac.doFinal(payload));
		var request = HttpRequest.newBuilder(URI.create(base + "/webhooks/github"))
				.timeout(Duration.ofSeconds(10))
				.header("Content-Type", "application/json")
				.header("X-GitHub-Event", "push")
				.header("X-GitHub-Delivery", UUID.randomUUID().toString())
				.header("X-Hub-Signature-256", signature)
				.POST(HttpRequest.BodyPublishers.ofByteArray(payload))
				.build();
		{
			var response = http.send(request, HttpResponse.BodyHandlers.ofString());
			assertEquals(202, response.statusCode(), "webhook: " + response.body());
		}
	}

	private static String diagnostics(List<Map<String, Object>> rows, Path runnerOutput) throws IOException {
		return rows + "\nRunner output:\n" + Files.readString(runnerOutput);
	}

	/**
	 * Creates a local repository whose {@code mvnw} stands in for the Maven wrapper. Inference selects
	 * {@code sh mvnw --batch-mode -DskipTests package} for build and {@code sh mvnw --batch-mode test} for
	 * test; the failing fixture exits 7 only for the test arguments, so its build succeeds and its test fails
	 * with a known exit code. The file mode can stay {@code 100644} because the wrapper is run through
	 * {@code sh}.
	 */
	private static String repository(Path sources, String name, boolean fail) throws Exception {
		var failTest = fail ? "[ \"$*\" = \"--batch-mode test\" ] && exit 7\n" : "";
		return repository(sources, name, "#!/bin/sh\necho fixture-$*\n" + failTest + "exit 0\n");
	}

	private static String repository(Path sources, String name, String wrapper) throws Exception {
		var path = Files.createDirectories(sources.resolve("fixture").resolve(name));
		command(path, null, "git", "init", "--quiet");
		var pom = "<project/>\n";
		var input = "commit refs/heads/main\n"
				+ "committer Fixture <fixture@example.invalid> 1767225600 +0000\n"
				+ "data 7\nfixture\n"
				+ "M 100644 inline pom.xml\n"
				+ "data " + pom.getBytes(StandardCharsets.UTF_8).length + "\n" + pom
				+ "M 100644 inline mvnw\n"
				+ "data " + wrapper.getBytes(StandardCharsets.UTF_8).length + "\n" + wrapper + "\n";
		command(path, input, "git", "fast-import", "--quiet");
		return command(path, null, "git", "rev-parse", "refs/heads/main").trim();
	}

	private static Identity identity(Path directory, String name, String san, String usage) throws Exception {
		var store = directory.resolve(name + ".p12");
		var keytool = Path.of(System.getProperty("java.home"), "bin", isWindows() ? "keytool.exe" : "keytool");
		command(directory, null, keytool.toString(),
				"-genkeypair",
				"-alias", "test",
				"-keyalg", "EC",
				"-groupname", "secp256r1",
				"-dname", "CN=" + name,
				"-validity", "2",
				"-ext", "SAN=" + san,
				"-ext", "EKU=" + usage,
				"-storetype", "PKCS12",
				"-keystore", store.toString(),
				"-storepass", KEYSTORE_PASSWORD);
		var keys = KeyStore.getInstance("PKCS12");
		try (var input = Files.newInputStream(store)) {
			keys.load(input, KEYSTORE_PASSWORD.toCharArray());
		}
		var certificate = directory.resolve(name + ".pem");
		var key = directory.resolve(name + "-key.pem");
		Files.writeString(certificate, pem("CERTIFICATE", keys.getCertificate("test").getEncoded()));
		Files.writeString(key, pem("PRIVATE KEY", keys.getKey("test", KEYSTORE_PASSWORD.toCharArray()).getEncoded()));
		return new Identity(certificate, key);
	}

	private static String pem(String type, byte[] bytes) {
		var body = Base64.getMimeEncoder(64, new byte[] {'\n'}).encodeToString(bytes);
		return "-----BEGIN " + type + "-----\n" + body + "\n-----END " + type + "-----\n";
	}

	private static String command(Path directory, String input, String... command) throws Exception {
		var output = Files.createTempFile(directory, "e2e-command-", ".log");
		var process = new ProcessBuilder(command)
				.directory(directory.toFile())
				.redirectErrorStream(true)
				.redirectOutput(output.toFile())
				.start();
		try (var stdin = process.getOutputStream()) {
			if (input != null) {
				stdin.write(input.getBytes(StandardCharsets.UTF_8));
			}
		}
		if (!process.waitFor(2, TimeUnit.MINUTES)) {
			process.destroyForcibly();
			throw new IllegalStateException(command[0] + " timed out");
		}
		var result = Files.readString(output);
		assertEquals(0, process.exitValue(), command[0] + " failed: " + result);
		return result;
	}

	private static boolean isWindows() {
		return System.getProperty("os.name").startsWith("Windows");
	}

	private static int freePort() throws IOException {
		try (var socket = new ServerSocket(0)) {
			return socket.getLocalPort();
		}
	}

	private static boolean listening(int port) {
		try (var socket = new Socket()) {
			socket.connect(new InetSocketAddress("127.0.0.1", port), 200);
			return true;
		} catch (IOException ex) {
			return false;
		}
	}

	private static void await(String boundary, Duration timeout, BooleanSupplier condition, Path runnerOutput)
			throws Exception {
		var deadline = System.nanoTime() + timeout.toNanos();
		while (System.nanoTime() < deadline) {
			if (condition.getAsBoolean()) {
				return;
			}
			Thread.sleep(200);
		}
		throw new AssertionError(boundary + " timed out; Runner output:\n" + Files.readString(runnerOutput));
	}

	private record Identity(Path certificate, Path key) { }

	private record Ports(int runner, int registration, int logs) { }
}
