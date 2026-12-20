package io.zeroyaml.controlplane.execution;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.UUID;
import javax.sql.DataSource;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.jdbc.autoconfigure.JdbcConnectionDetails;
import org.springframework.boot.jdbc.test.autoconfigure.JdbcTest;
import org.springframework.boot.jdbc.test.autoconfigure.AutoConfigureTestDatabase;
import org.springframework.boot.testcontainers.context.ImportTestcontainers;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.boot.web.server.autoconfigure.ServerProperties;
import org.springframework.boot.web.server.Ssl;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import io.zeroyaml.controlplane.PostgresTestContainer;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.ServerInterceptors;
import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.ServerInterceptor;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.Metadata;
import io.zeroyaml.contracts.runner.v1.*;
import com.google.protobuf.ByteString;

/** Real migration, PostgreSQL, filesystem, gRPC upload and HTTP download integration. */
@DisabledOnOs(value = OS.WINDOWS, disabledReason = "Artifact storage requires POSIX permissions and directory sync")
@JdbcTest
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@ImportTestcontainers(PostgresTestContainer.class)
@Transactional(propagation = Propagation.NOT_SUPPORTED)
class JobArtifactIntegrationTest {
	@Autowired JdbcClient jdbc;
	@Autowired DataSource dataSource;
	@Autowired JdbcConnectionDetails connectionDetails;
	@Autowired PlatformTransactionManager transactions;
	@TempDir Path directory;
	UUID job;
	long run;
	JobArtifactStore store;

	@BeforeEach void setup() throws Exception {
		jdbc.sql("DELETE FROM job_artifact").update();
		resetQuota();
		job=UUID.randomUUID();
		run=jdbc.sql("INSERT INTO pipeline_run(pipeline_id,repository_location,revision,created_at) VALUES (:id,'https://example.test/repo','abc',CURRENT_TIMESTAMP) RETURNING id")
				.param("id",UUID.randomUUID()).query(Long.class).single();
		jdbc.sql("INSERT INTO job(id,pipeline_run_id,step_name,step_position,repository_location,revision,command_json,working_directory,status,created_at,queued_at,runner_id,runner_instance_id,step_dependencies) VALUES (:id,:run,'build',1,'https://example.test/repo','abc','[\"true\"]','.', 'QUEUED',CURRENT_TIMESTAMP,CURRENT_TIMESTAMP,'runner','instance','[]')")
				.param("id",job).param("run",run).update();
		store=new JobArtifactStore(jdbc, transactions, dataSource, directory.toString(),8,12,604800);
		store.reap();
	}

	private void resetQuota() {
		jdbc.sql("DELETE FROM job_artifact_disk_charge").update();
		jdbc.sql("UPDATE job_artifact_disk_quota SET initialized = FALSE, used_bytes = 0, unmanaged_bytes = 0 WHERE singleton").update();
	}

	private long chargedBytes() {
		return jdbc.sql("SELECT used_bytes FROM job_artifact_disk_quota WHERE singleton").query(Long.class).single();
	}

	@Test void uploadsWithOneConnectionAndReaperHasBoundedContention() throws Exception {
		var source = (com.zaxxer.hikari.HikariDataSource) dataSource;
		try (var pool = new com.zaxxer.hikari.HikariDataSource()) {
			pool.setJdbcUrl(source.getJdbcUrl()); pool.setUsername(source.getUsername()); pool.setPassword(source.getPassword());
			pool.setMaximumPoolSize(1); pool.setConnectionTimeout(1000);
			var singleJdbc=JdbcClient.create(pool);
			var singleTransactions=new org.springframework.jdbc.support.JdbcTransactionManager(pool);
			var singleStore=new JobArtifactStore(singleJdbc,singleTransactions,pool,directory.toString(),8,12,604800);
			singleStore.put(job,"runner","instance",0,new byte[]{1},false);
			singleStore.put(job,"runner","instance",1,new byte[0],true);
			try (var held=pool.getConnection(); var lock=held.createStatement()) {
				lock.execute("SELECT pg_advisory_lock(178178)");
				try {
					assertTimeoutPreemptively(java.time.Duration.ofSeconds(2), () -> assertThrows(org.springframework.dao.DataAccessException.class,store::reap));
				} finally { lock.execute("SELECT pg_advisory_unlock(178178)"); }
			}
			try(var stream=singleStore.open(run,job)) { assertArrayEquals(new byte[]{1},stream.stream().readAllBytes()); }
		}
	}

	@Test void stalledArtifactSyncLeavesSingleLifecycleConnectionAvailable() throws Exception {
		var syncing = new CountDownLatch(1);
		var resume = new CountDownLatch(1);
		try (var lifecycle = new com.zaxxer.hikari.HikariDataSource();
				var artifacts = new ArtifactDatabase(connectionDetails);
				var workers = Executors.newVirtualThreadPerTaskExecutor()) {
			lifecycle.setJdbcUrl(connectionDetails.getJdbcUrl());
			lifecycle.setUsername(connectionDetails.getUsername());
			lifecycle.setPassword(connectionDetails.getPassword());
			lifecycle.setMaximumPoolSize(1);
			lifecycle.setConnectionTimeout(1000);
			var lifecycleJdbc = JdbcClient.create(lifecycle);
			var isolated = new JobArtifactStore(artifacts, directory.toString(), 8, 12, 604800) {
				@Override void syncDirectory(Path path) throws java.io.IOException {
					syncing.countDown();
					try {
						if (!resume.await(10, TimeUnit.SECONDS)) { throw new java.io.IOException("test did not release sync"); }
					} catch (InterruptedException interrupted) {
						Thread.currentThread().interrupt();
						throw new java.io.IOException(interrupted);
					}
					super.syncDirectory(path);
				}
			};
			isolated.put(job, "runner", "instance", 0, new byte[]{1}, false);
			var publication = workers.submit(() -> isolated.put(job, "runner", "instance", 1, new byte[0], true));
			try {
				assertTrue(syncing.await(5, TimeUnit.SECONDS));
				assertEquals(1, artifacts.source().getHikariPoolMXBean().getActiveConnections());
				var lifecycleJob = workers.submit(() -> lifecycleJdbc.sql(
						"UPDATE job SET status='RUNNING', started_at=CURRENT_TIMESTAMP WHERE id=:id AND status='QUEUED'")
						.param("id", job).update());
				assertEquals(1, lifecycleJob.get(3, TimeUnit.SECONDS));
				assertFalse(publication.isDone());
			} finally {
				resume.countDown();
			}
			publication.get(5, TimeUnit.SECONDS);
			try (var input = isolated.open(run, job)) {
				assertNotNull(input);
				assertArrayEquals(new byte[]{1}, input.stream().readAllBytes());
			}
		}
	}

	@Test void quotaLockRefusalForCompletionIsRetryableWithoutChangingStagedState() throws Exception {
		byte[] content = new byte[64 << 10];
		content[0] = 42;
		var large = new JobArtifactStore(jdbc, transactions, dataSource, directory.toString(), 2L << 20, 3L << 20, 60);
		large.put(job, "runner", "instance", 0, content, false);
		long charge = chargedBytes();
		assertTrue(charge > content.length);
		var marker = PutArtifactRequest.newBuilder().setJobId(job.toString()).setRunnerId("runner")
				.setInstanceId("instance").setOffset(content.length).setComplete(true).build();
		var service = new GrpcJobArtifactService(large);
		var failure = new java.util.concurrent.atomic.AtomicReference<Throwable>();
		var completed = new AtomicInteger();
		var observer = new io.grpc.stub.StreamObserver<PutArtifactResponse>() {
			public void onNext(PutArtifactResponse value) { }
			public void onError(Throwable error) { failure.set(error); }
			public void onCompleted() { completed.incrementAndGet(); }
		};
		var runner = Context.current().withValue(JobLogAuthentication.RUNNER_ID, "runner");
		try (var held = dataSource.getConnection(); var lock = held.createStatement()) {
			lock.execute("SELECT pg_advisory_lock(178178)");
			try {
				runner.run(() -> service.putArtifact(marker, observer));
				assertNotNull(failure.get());
				assertEquals(Status.Code.ABORTED, Status.fromThrowable(failure.get()).getCode());
				assertEquals(0, completed.get());
				assertEquals(charge, chargedBytes());
				assertNull(large.open(run, job));
				assertEquals(content.length, Files.size(directory.resolve(job + ".tar")));
			} finally {
				lock.execute("SELECT pg_advisory_unlock(178178)");
			}
		}
		failure.set(null);
		runner.run(() -> service.putArtifact(marker, observer));
		assertNull(failure.get());
		assertEquals(1, completed.get());
		assertEquals(content.length, chargedBytes());
		try (var input = large.open(run, job)) {
			assertNotNull(input);
			assertArrayEquals(content, input.stream().readAllBytes());
		}
		runner.run(() -> service.putArtifact(marker, observer));
		assertNotNull(failure.get());
		assertEquals(Status.Code.FAILED_PRECONDITION, Status.fromThrowable(failure.get()).getCode());
		assertEquals(1, completed.get());
		assertEquals(content.length, chargedBytes());
	}

	@Test void reservesBeforeWritingAndReusesHeadroomAcrossChunks() throws Exception {
		var managers = new java.util.ArrayList<PlatformTransactionManager>();
		var large = new JobArtifactStore(jdbc, transactions, dataSource, directory.toString(), 2L << 20, 3L << 20, 604800) {
			@Override PlatformTransactionManager uploadManager(DataSource single) {
				var manager = spy(super.uploadManager(single)); managers.add(manager); return manager;
			}
		};
		byte[] chunk = new byte[64 << 10];
		for (int i = 0; i < 3; i++) {
			large.put(job, "runner", "instance", (long) i * chunk.length, chunk, false);
			assertEquals(1L << 20, chargedBytes());
		}
		// Three append transactions, but only one independent durable reservation.
		assertEquals(3,managers.size());
		verify(managers.get(0),times(2)).getTransaction(any());
		verify(managers.get(1),times(1)).getTransaction(any());
		verify(managers.get(2),times(1)).getTransaction(any());
		long published = 3L * chunk.length;
		large.put(job, "runner", "instance", published, new byte[0], true);
		assertEquals(published, chargedBytes());
		try (var input = large.open(run, job)) {
			assertNotNull(input);
			assertEquals(published, input.sizeBytes());
			assertEquals(published, input.stream().readAllBytes().length);
		}
	}

	@Test void publicationFailsClosedWhenDirectorySyncFails() throws Exception {
		var guarded = spy(store);
		guarded.put(job, "runner", "instance", 0, new byte[]{1}, false);
		verify(guarded, never()).syncDirectory(any());
		doThrow(new java.io.IOException("synthetic directory sync failure")).when(guarded).syncDirectory(any());
		assertEquals(Status.Code.INTERNAL, assertThrows(StatusRuntimeException.class,
				() -> guarded.put(job, "runner", "instance", 1, new byte[0], true)).getStatus().getCode());
		assertNull(store.open(run, job));
		assertEquals(1L, chargedBytes());
		store.put(job, "runner", "instance", 1, new byte[0], true);
		try (var input = store.open(run, job)) {
			assertNotNull(input);
			assertEquals(1, input.stream().read());
		}
	}

	@Test void createsPrivateDirectoryAndRejectsSharedPermissions() throws Exception {
		var nested = directory.resolve("new").resolve("artifacts");
		new JobArtifactStore(jdbc, transactions, dataSource, nested.toString(), 8, 12, 604800);
		assertEquals(java.nio.file.attribute.PosixFilePermissions.fromString("rwx------"),
				Files.getPosixFilePermissions(nested));
		var shared = java.nio.file.attribute.PosixFilePermissions.fromString("rwxr-x---");
		Files.setPosixFilePermissions(nested, shared);
		assertThrows(IllegalStateException.class,
				() -> new JobArtifactStore(jdbc, transactions, dataSource, nested.toString(), 8, 12, 604800));
		assertEquals(shared, Files.getPosixFilePermissions(nested));
	}

	@Test void rejectsPrivateDirectoryWithoutOwnerReadOrSearch() throws Exception {
		var nested = Files.createDirectory(directory.resolve("restricted"));
		var ownerMode = java.nio.file.attribute.PosixFilePermissions.fromString("rwx------");
		try {
			for (String mode : new String[]{"-wx------", "rw-------"}) {
				Files.setPosixFilePermissions(nested, java.nio.file.attribute.PosixFilePermissions.fromString(mode));
				var error = assertThrows(IllegalStateException.class,
						() -> new JobArtifactStore(jdbc, transactions, dataSource, nested.toString(), 8, 12, 604800));
				assertTrue(error.getMessage().contains("owner mode 0700"));
			}
		} finally {
			Files.setPosixFilePermissions(nested, ownerMode);
		}
	}

	@Test void uploadsOverGrpcAndDownloadsOnlyPublishedRunScopedBytesAfterRestart() throws Exception {
		var name=InProcessServerBuilder.generateName();
		var server=InProcessServerBuilder.forName(name).directExecutor().addService(ServerInterceptors.intercept(
			new GrpcJobArtifactService(store),new ServerInterceptor() {
				public <Q,R> ServerCall.Listener<Q> interceptCall(ServerCall<Q,R> call,Metadata headers,ServerCallHandler<Q,R> next) {
					return Contexts.interceptCall(Context.current().withValue(JobLogAuthentication.RUNNER_ID,"runner"),call,headers,next);
				}
			})).build().start();
		var channel=InProcessChannelBuilder.forName(name).directExecutor().build();
		byte[] data={0,(byte)255,1};
		try {
			var client=JobArtifactServiceGrpc.newBlockingStub(channel);
			var request=PutArtifactRequest.newBuilder().setJobId(job.toString()).setRunnerId("runner").setInstanceId("instance");
			client.putArtifact(request.setContent(ByteString.copyFrom(data)).build());
			assertNull(store.open(run,job));
			client.putArtifact(request.clearContent().setOffset(3).setComplete(true).build());
			store=new JobArtifactStore(jdbc, transactions, dataSource, directory.toString(),8,12,604800);
			assertNull(store.open(run+1,job));
			var properties=new ServerProperties(); var ssl=new Ssl(); ssl.setEnabled(true); properties.setSsl(ssl);
			properties.setForwardHeadersStrategy(ServerProperties.ForwardHeadersStrategy.NONE);
			String token="test-artifact-read-token-000000000001";
			var mvc=MockMvcBuilders.standaloneSetup(new JobArtifactReadController(store,new JobLogReadProperties(token),properties)).build();
			String path="/api/v1/pipeline-runs/"+run+"/jobs/"+job+"/artifacts";
			mvc.perform(get(path).secure(true).header("Authorization","Bearer "+token))
				.andExpect(status().isOk()).andExpect(content().bytes(data))
				.andExpect(header().longValue("Content-Length", data.length))
				.andExpect(header().string("Content-Disposition","attachment; filename=artifacts.tar"));
			mvc.perform(get(path).secure(true)).andExpect(status().isUnauthorized());
			String malformed = "/api/v1/pipeline-runs/not-numeric/jobs/" + job + "/artifacts";
			mvc.perform(get(malformed)).andExpect(status().isForbidden());
			mvc.perform(get(malformed).secure(true)).andExpect(status().isUnauthorized());
			mvc.perform(get(malformed).secure(true).header("Authorization", "Bearer " + token))
					.andExpect(status().isBadRequest());
			var disabled = MockMvcBuilders.standaloneSetup(
					new JobArtifactReadController(store, new JobLogReadProperties(""), properties)).build();
			disabled.perform(get(malformed)).andExpect(status().isNotFound());
			mvc.perform(get(path).header("Authorization","Bearer "+token)).andExpect(status().isForbidden());
			mvc.perform(get(path.replace("/"+run+"/","/"+(run+1)+"/")).secure(true).header("Authorization","Bearer "+token)).andExpect(status().isNotFound());
		} finally { channel.shutdownNow(); server.shutdownNow(); }
	}

	@Test void refusesWrongAssignmentOffsetsOversizeAndFurtherWrites() {
		assertEquals(Status.Code.PERMISSION_DENIED,assertThrows(StatusRuntimeException.class,()->store.put(job,"other","instance",0,new byte[]{1},false)).getStatus().getCode());
		assertThrows(StatusRuntimeException.class,()->store.put(job,"runner","instance",1,new byte[]{1},false));
		store.put(job,"runner","instance",0,new byte[8],false);
		assertEquals(Status.Code.RESOURCE_EXHAUSTED,assertThrows(StatusRuntimeException.class,()->store.put(job,"runner","instance",8,new byte[]{1},false)).getStatus().getCode());
		store.put(job,"runner","instance",8,new byte[0],true);
		assertThrows(StatusRuntimeException.class,()->store.put(job,"runner","instance",8,new byte[0],true));
	}

	@Test void enforcesGlobalCapacityAndRecoversAnUncommittedTail() throws Exception {
		store.put(job, "runner", "instance", 0, new byte[6], false);
		var other = addRunnerJob(2);
		store.put(other, "runner", "instance", 0, new byte[4], false);
		assertThrows(org.springframework.transaction.TransactionSystemException.class,
				() -> failAfterReservation().put(job, "runner", "instance", 6, new byte[2], false));
		assertEquals(8, Files.size(directory.resolve(job+".tar")));
		assertEquals(12, chargedBytes());

		var restarted = new JobArtifactStore(jdbc, transactions, dataSource, directory.toString(),8,12,604800);
		assertEquals(Status.Code.RESOURCE_EXHAUSTED, assertThrows(StatusRuntimeException.class,
				() -> restarted.put(other, "runner", "instance", 4, new byte[1], false)).getStatus().getCode());
		restarted.reap();
		assertEquals(6, Files.size(directory.resolve(job+".tar")));
		assertEquals(10, chargedBytes());
		restarted.put(other, "runner", "instance", 4, new byte[2], false);
		assertEquals(12, chargedBytes());
	}

	@Test void retriesStagedFileSyncBeforeReleasingQuotaEvenAfterTruncation() throws Exception {
		store.put(job, "runner", "instance", 0, new byte[6], false);
		assertThrows(org.springframework.transaction.TransactionSystemException.class,
				() -> failAfterReservation().put(job, "runner", "instance", 6, new byte[2], false));
		var archive = directory.resolve(job + ".tar");
		assertEquals(8, Files.size(archive));
		assertEquals(8, chargedBytes());

		var reaper = spy(store);
		doThrow(new java.io.IOException("staged file sync interrupted")).doCallRealMethod()
				.when(reaper).syncStagedFile(any());
		reaper.reap();
		assertEquals(6, Files.size(archive));
		assertEquals(8, chargedBytes());

		reaper.reap();
		verify(reaper, times(2)).syncStagedFile(any());
		assertEquals(6, Files.size(archive));
		assertEquals(6, chargedBytes());
	}

	@Test void chargesAFirstChunkOrphanUntilReaperRemovesIt() throws Exception {
		assertThrows(org.springframework.transaction.TransactionSystemException.class,
				() -> failAfterReservation().put(job, "runner", "instance", 0, new byte[8], false));
		assertEquals(8, Files.size(directory.resolve(job+".tar")));
		// The staging row is deliberately committed before the append. Removing
		// the synthetic Job cascades only metadata, not the durable disk charge.
		assertEquals(0L, jdbc.sql("SELECT size_bytes FROM job_artifact WHERE job_id = :job")
				.param("job", job).query(Long.class).single());
		jdbc.sql("DELETE FROM job WHERE id = :job").param("job", job).update();
		assertEquals(8, chargedBytes());
		var other = addRunnerJob(2);
		assertEquals(Status.Code.RESOURCE_EXHAUSTED, assertThrows(StatusRuntimeException.class,
				() -> store.put(other, "runner", "instance", 0, new byte[5], false)).getStatus().getCode());
		store.reap();
		assertFalse(Files.exists(directory.resolve(job+".tar")));
		assertEquals(0, chargedBytes());
		store.put(other, "runner", "instance", 0, new byte[5], false);
	}

	@Test void blocksUploadsUntilUpgradeInventoryAndKeepsBusyOrphansCharged() throws Exception {
		var other = addRunnerJob(2);
		var orphan = Files.write(directory.resolve(job+".tar"), new byte[8]).toRealPath();
		resetQuota();
		assertEquals(Status.Code.UNAVAILABLE, assertThrows(StatusRuntimeException.class,
				() -> store.put(other, "runner", "instance", 0, new byte[5], false)).getStatus().getCode());
		try (var active = ArtifactReadLeases.open(orphan)) {
			store.reap();
			assertEquals(8, chargedBytes());
			assertEquals(Status.Code.RESOURCE_EXHAUSTED, assertThrows(StatusRuntimeException.class,
					() -> store.put(other, "runner", "instance", 0, new byte[5], false)).getStatus().getCode());
		}
		store.reap();
		assertEquals(0, chargedBytes());
		assertFalse(Files.exists(orphan));
	}

	@Test void firstAppendDoesNotHoldPipelineParentLocksWhileStorageIsStalled() throws Exception {
		var reserved = new CountDownLatch(1);
		var resume = new CountDownLatch(1);
		var actual = new java.util.concurrent.atomic.AtomicReference<PlatformTransactionManager>();
		var pausedTransactions = mock(PlatformTransactionManager.class);
		when(pausedTransactions.getTransaction(any())).thenAnswer(call -> actual.get().getTransaction(call.getArgument(0)));
		var commits = new AtomicInteger();
		doAnswer(call -> {
			actual.get().commit(call.getArgument(0));
			if (commits.incrementAndGet() == 1) {
				// Pause immediately before the append, while the outer advisory transaction is still live.
				reserved.countDown();
				assertTrue(resume.await(10, TimeUnit.SECONDS));
			}
			return null;
		}).when(pausedTransactions).commit(any());
		doAnswer(call -> {
			actual.get().rollback(call.getArgument(0));
			return null;
		}).when(pausedTransactions).rollback(any());
		var paused = new JobArtifactStore(jdbc, transactions, dataSource, directory.toString(),8,12,604800) {
			@Override PlatformTransactionManager uploadManager(DataSource single) {
				actual.set(super.uploadManager(single)); return pausedTransactions;
			}
		};

		try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
			var upload = workers.submit(() -> paused.put(job, "runner", "instance", 0, new byte[]{1}, false));
			try {
				assertTrue(reserved.await(5, TimeUnit.SECONDS));
				new TransactionTemplate(transactions).executeWithoutResult(tx -> {
					assertEquals(job, jdbc.sql("SELECT id FROM job WHERE id = :id FOR UPDATE NOWAIT")
							.param("id", job).query(UUID.class).single());
					assertEquals(run, jdbc.sql("SELECT id FROM pipeline_run WHERE id = :id FOR UPDATE NOWAIT")
							.param("id", run).query(Long.class).single());
				});
				assertEquals(0L, jdbc.sql("SELECT size_bytes FROM job_artifact WHERE job_id = :job")
						.param("job", job).query(Long.class).single());
				assertFalse(Files.exists(directory.resolve(job+".tar")));
			} finally {
				resume.countDown();
			}
			upload.get(5, TimeUnit.SECONDS);
		}
		assertEquals(1L, Files.size(directory.resolve(job+".tar")));
	}

	@Test void malformedEntriesDoNotPreventUpgradeInventoryAndStillChargeRegularBytes() throws Exception {
		var unknown = Files.write(directory.resolve("not-a-job.tar"), new byte[8]);
		var invalid = Files.createDirectory(directory.resolve("not-a-file.tar"));
		resetQuota();
		store.reap();
		assertTrue(Files.isRegularFile(unknown));
		assertTrue(Files.isDirectory(invalid));
		assertEquals(8L, chargedBytes());
		var limit = assertThrows(StatusRuntimeException.class,
				() -> store.put(job, "runner", "instance", 0, new byte[5], false)).getStatus();
		assertEquals(Status.Code.RESOURCE_EXHAUSTED, limit.getCode());
		assertEquals("Aggregate artifact byte quota exceeded", limit.getDescription());
		store.put(job, "runner", "instance", 0, new byte[4], false);
		assertEquals(12L, chargedBytes());
	}

	@Test void aFailedCandidateKeepsItsChargeAndDoesNotStopLaterCleanup() throws Exception {
		var broken = addRunnerJob(new UUID(Long.MIN_VALUE, Long.MIN_VALUE), 2);
		store.put(broken, "runner", "instance", 0, new byte[3], false);
		store.put(job, "runner", "instance", 0, new byte[4], false);
		jdbc.sql("UPDATE job_artifact SET expires_at = CURRENT_TIMESTAMP - INTERVAL '1 second'").update();
		var invalid = directory.resolve(broken+".tar");
		Files.move(invalid, directory.resolve("preserved-fixture"));
		Files.createDirectory(invalid);

		store.reap();

		assertTrue(Files.isDirectory(invalid));
		assertFalse(Files.exists(directory.resolve(job+".tar")));
		assertEquals(3L, chargedBytes());
		assertEquals(1L, jdbc.sql("SELECT COUNT(*) FROM job_artifact WHERE job_id = :job")
				.param("job", broken).query(Long.class).single());
	}

	private JobArtifactStore failAfterReservation() throws Exception {
		var actual = new java.util.concurrent.atomic.AtomicReference<PlatformTransactionManager>();
		var failingTransactions = mock(PlatformTransactionManager.class);
		when(failingTransactions.getTransaction(any())).thenAnswer(call -> actual.get().getTransaction(call.getArgument(0)));
		var commits = new AtomicInteger();
		doAnswer(call -> {
			if (commits.incrementAndGet() == 1) {
				actual.get().commit(call.getArgument(0)); // Keep the real durable inner reservation.
			} else {
				actual.get().rollback(call.getArgument(0));
				throw new org.springframework.transaction.TransactionSystemException("simulated append commit failure");
			}
			return null;
		}).when(failingTransactions).commit(any());
		doAnswer(call -> {
			actual.get().rollback(call.getArgument(0));
			return null;
		}).when(failingTransactions).rollback(any());
		return new JobArtifactStore(jdbc, transactions, dataSource, directory.toString(),8,12,604800) {
			@Override PlatformTransactionManager uploadManager(DataSource single) {
				actual.set(super.uploadManager(single)); return failingTransactions;
			}
		};
	}

	@Test void returnsServiceUnavailableAfterBoundedWaitForTheArtifactAccountingLock() throws Exception {
		store.put(job, "runner", "instance", 0, new byte[]{1}, false);
		store.put(job, "runner", "instance", 1, new byte[0], true);
		var properties = new ServerProperties();
		var ssl = new Ssl();
		ssl.setEnabled(true);
		properties.setSsl(ssl);
		properties.setForwardHeadersStrategy(ServerProperties.ForwardHeadersStrategy.NONE);
		String token = "test-artifact-read-token-000000000001";
		var mvc = MockMvcBuilders.standaloneSetup(
				new JobArtifactReadController(store,new JobLogReadProperties(token),properties)).build();
		String path = "/api/v1/pipeline-runs/"+run+"/jobs/"+job+"/artifacts";
		var locked = new CountDownLatch(1);
		var release = new CountDownLatch(1);
		try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
			var writer = workers.submit(() -> new TransactionTemplate(transactions).executeWithoutResult(tx -> {
				jdbc.sql("SELECT pg_advisory_xact_lock(178179, :key)").param("key",job.hashCode()).query(rs -> { rs.next(); return 0; });
				locked.countDown();
				try { assertTrue(release.await(10, TimeUnit.SECONDS)); }
				catch (InterruptedException interrupted) { throw new AssertionError(interrupted); }
			}));
			try {
				assertTrue(locked.await(5, TimeUnit.SECONDS));
				workers.submit(() -> mvc.perform(get(path).secure(true).header("Authorization", "Bearer "+token))
						.andExpect(status().isServiceUnavailable()).andExpect(header().string("Retry-After", "1")))
						.get(5, TimeUnit.SECONDS);
			} finally {
				release.countDown();
			}
			writer.get(5, TimeUnit.SECONDS);
		}
		mvc.perform(get(path).secure(true).header("Authorization", "Bearer "+token))
				.andExpect(status().isOk());
	}

	@Test void stalledPublicationDoesNotBlockAnotherJobsCompleteUploadOrDownload() throws Exception {
		store.put(job,"runner","instance",0,new byte[8],false);
		var other=addRunnerJob(2);
		var blocked=new CountDownLatch(1);
		var resume=new CountDownLatch(1);
		var calls=new AtomicInteger();
		var slow=spy(store);
		doAnswer(call -> {
			if (calls.incrementAndGet()==1) { blocked.countDown(); assertTrue(resume.await(10,TimeUnit.SECONDS)); }
			return call.callRealMethod();
		}).when(slow).syncDirectory(any());
		try (var workers=Executors.newVirtualThreadPerTaskExecutor()) {
			var first=workers.submit(() -> slow.put(job,"runner","instance",8,new byte[0],true));
			try {
				assertTrue(blocked.await(5,TimeUnit.SECONDS));
				var second=workers.submit(() -> {
					slow.put(other,"runner","instance",0,new byte[4],false);
					slow.put(other,"runner","instance",4,new byte[0],true);
					try (var archive=slow.open(run,other)) { assertEquals(4,archive.stream().readAllBytes().length); }
					return null;
				});
				second.get(5,TimeUnit.SECONDS);
			} finally { resume.countDown(); }
			first.get(5,TimeUnit.SECONDS);
		}
		assertEquals(12,chargedBytes());
	}

	@Test void concurrentFirstChunksLeaveReconciliationToTheReaper() throws Exception {
		store.put(job, "runner", "instance", 0, new byte[]{1}, false);
		store.put(job, "runner", "instance", 1, new byte[0], true);
		var orphan = directory.resolve(UUID.randomUUID()+".tar");
		Files.createFile(orphan);
		for (int n = 0; n < 127; n++) {
			Files.createFile(directory.resolve(UUID.randomUUID()+".tar"));
		}
		var second = addRunnerJob(2);
		var third = addRunnerJob(3);
		var ready = new CountDownLatch(2);
		var start = new CountDownLatch(1);
		try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
			var firstUpload = workers.submit(() -> startUpload(second, ready, start));
			var secondUpload = workers.submit(() -> startUpload(third, ready, start));
			assertTrue(ready.await(5, TimeUnit.SECONDS));
			start.countDown();
			firstUpload.get(10, TimeUnit.SECONDS);
			secondUpload.get(10, TimeUnit.SECONDS);
		}
		assertEquals(1, Files.size(directory.resolve(second+".tar")));
		assertEquals(1, Files.size(directory.resolve(third+".tar")));
		assertTrue(Files.exists(orphan), "Upload admission must not reconcile unrelated files");
		try (var published = store.open(run, job)) {
			assertEquals(1, published.stream().read());
		}
		assertTrue(Files.exists(orphan), "Download admission must not reconcile unrelated files");
		store.reap();
		assertFalse(Files.exists(orphan));
		assertEquals(1, Files.size(directory.resolve(second+".tar")));
		assertEquals(1, Files.size(directory.resolve(third+".tar")));
	}

	private UUID addRunnerJob(int position) {
		return addRunnerJob(UUID.randomUUID(), position);
	}

	private UUID addRunnerJob(UUID id, int position) {
		jdbc.sql("INSERT INTO job(id,pipeline_run_id,step_name,step_position,repository_location,revision,command_json,working_directory,status,created_at,queued_at,runner_id,runner_instance_id,step_dependencies) VALUES (:id,:run,:step,:position,'https://example.test/repo','abc','[\"true\"]','.', 'QUEUED',CURRENT_TIMESTAMP,CURRENT_TIMESTAMP,'runner','instance','[]')")
				.param("id", id).param("run", run).param("step", "upload-"+position).param("position", position).update();
		return id;
	}

	private Void startUpload(UUID id, CountDownLatch ready, CountDownLatch start) throws InterruptedException {
		ready.countDown();
		assertTrue(start.await(5, TimeUnit.SECONDS));
		var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
		while (true) {
			try {
				store.put(id, "runner", "instance", 0, new byte[]{2}, false);
				return null;
			} catch (JobArtifactStore.UploadBusy busy) {
				if (System.nanoTime() >= deadline) { throw busy; }
				Thread.sleep(10);
			}
		}
	}

	@Test void incompleteDirectorySyncKeepsChargeEvenWhenRetryFindsTheFileAbsent() throws Exception {
		store.put(job, "runner", "instance", 0, new byte[]{1}, false);
		store.put(job, "runner", "instance", 1, new byte[0], true);
		jdbc.sql("UPDATE job_artifact SET expires_at = CURRENT_TIMESTAMP - INTERVAL '1 second' WHERE job_id=:id")
				.param("id", job).update();
		var reaper = spy(store);
		doThrow(new java.io.IOException("directory sync interrupted")).doCallRealMethod().when(reaper).syncDirectory(any());

		reaper.reap();
		assertFalse(Files.exists(directory.resolve(job + ".tar")));
		assertEquals(1, chargedBytes(), "unlink alone must not release quota");
		assertEquals(1L, jdbc.sql("SELECT COUNT(*) FROM job_artifact WHERE job_id=:id")
				.param("id", job).query(Long.class).single());

		reaper.reap();
		verify(reaper, times(2)).syncDirectory(directory.toRealPath());
		assertEquals(0, chargedBytes());
		assertEquals(0L, jdbc.sql("SELECT COUNT(*) FROM job_artifact WHERE job_id=:id")
				.param("id", job).query(Long.class).single());
	}

	@Test void accountingLockRejectsBeforeMutationAndAllowsRetryAfterRelease() {
		var request = PutArtifactRequest.newBuilder().setJobId(job.toString())
				.setRunnerId("runner").setInstanceId("instance").setContent(ByteString.copyFrom(new byte[]{1})).build();
		var service = new GrpcJobArtifactService(store);
		var response = new java.util.concurrent.atomic.AtomicReference<Throwable>();
		var completed = new java.util.concurrent.atomic.AtomicBoolean();
		var observer = new io.grpc.stub.StreamObserver<PutArtifactResponse>() {
			public void onNext(PutArtifactResponse value) { }
			public void onError(Throwable error) { response.set(error); }
			public void onCompleted() { completed.set(true); }
		};
		var runner = Context.current().withValue(JobLogAuthentication.RUNNER_ID, "runner");
		var lockingTransaction = new TransactionTemplate(transactions);
		try (var worker = Executors.newVirtualThreadPerTaskExecutor()) {
			lockingTransaction.executeWithoutResult(tx -> {
				jdbc.sql("SELECT pg_advisory_xact_lock(178178)").query(rs -> { rs.next(); return 0; });
				var rejected = worker.submit(() -> runner.run(() -> service.putArtifact(request, observer)));
				assertDoesNotThrow(() -> { rejected.get(2, TimeUnit.SECONDS); });
				assertEquals(Status.Code.ABORTED, Status.fromThrowable(response.get()).getCode());
				assertFalse(completed.get());
				assertEquals(0, chargedBytes());
				assertFalse(Files.exists(directory.resolve(job + ".tar")));
				assertEquals(0L, jdbc.sql("SELECT COUNT(*) FROM job_artifact WHERE job_id=:id")
						.param("id", job).query(Long.class).single());
			});
		}
		response.set(null);
		runner.run(() -> service.putArtifact(request, observer));
		assertNull(response.get());
		assertTrue(completed.get());
		assertEquals(1, chargedBytes());
	}

	@Test void abandonedUploadsExpireWithoutWaitingForPublishedRetention() throws Exception {
		store.put(job,"runner","instance",0,new byte[]{1},false);
		jdbc.sql("UPDATE job_artifact SET last_activity_at=CURRENT_TIMESTAMP-INTERVAL '6 minutes' WHERE job_id=:id").param("id",job).update();
		store.reap();
		assertEquals(0L,jdbc.sql("SELECT COUNT(*) FROM job_artifact WHERE job_id=:id").param("id",job).query(Long.class).single());
		assertFalse(java.nio.file.Files.exists(directory.resolve(job+".tar")));
	}

	@Test void expiredArchivesStayChargedUntilAllReplicaReadersClose() throws Exception {
		store.put(job,"runner","instance",0,new byte[8],false);
		store.put(job,"runner","instance",8,new byte[0],true);
		var otherReplica=new JobArtifactStore(jdbc, transactions, dataSource, directory.toString(),8,12,604800);
		var first=store.open(run,job);
		var second=store.open(run,job);
		try {
			jdbc.sql("UPDATE job_artifact SET expires_at=CURRENT_TIMESTAMP-INTERVAL '1 second' WHERE job_id=:id").param("id",job).update();
			otherReplica.reap();
			assertEquals(8,java.nio.file.Files.size(directory.resolve(job+".tar")));
			assertEquals(8, chargedBytes());
			first.close();
			otherReplica.reap();
			assertTrue(java.nio.file.Files.exists(directory.resolve(job+".tar")));
		} finally { first.close(); second.close(); }
		otherReplica.reap();
		assertFalse(java.nio.file.Files.exists(directory.resolve(job+".tar")));
		assertEquals(0, chargedBytes());
	}

	@Test void releasesTheDownloadLeaseWhenCommitFails() throws Exception {
		store.put(job,"runner","instance",0,new byte[]{1},false);
		store.put(job,"runner","instance",1,new byte[0],true);

		var failingTransactions = mock(PlatformTransactionManager.class);
		when(failingTransactions.getTransaction(any())).thenAnswer(call -> transactions.getTransaction(call.getArgument(0)));
		var commitFailure = new org.springframework.transaction.TransactionSystemException("simulated commit failure");
		doAnswer(call -> {
			transactions.rollback(call.getArgument(0));
			throw commitFailure;
		}).when(failingTransactions).commit(any());
		var reader = new JobArtifactStore(jdbc, failingTransactions, dataSource, directory.toString(),8,12,604800);
		assertSame(commitFailure, assertThrows(org.springframework.transaction.TransactionSystemException.class,
				() -> reader.open(run,job)));

		jdbc.sql("UPDATE job_artifact SET expires_at=CURRENT_TIMESTAMP-INTERVAL '1 second' WHERE job_id=:id")
				.param("id",job).update();
		store.reap();
		assertFalse(java.nio.file.Files.exists(directory.resolve(job+".tar")));
		assertNull(store.open(run,job));
	}

	@Test void expiresPublishedAndIncompleteBundlesWithoutDownloadsExtendingRetention() throws Exception {
		store.put(job,"runner","instance",0,new byte[]{1},false);
		jdbc.sql("UPDATE job_artifact SET expires_at=CURRENT_TIMESTAMP-INTERVAL '1 second' WHERE job_id=:id").param("id",job).update();
		store.reap();
		assertNull(store.open(run,job));
		assertFalse(java.nio.file.Files.exists(directory.resolve(job+".tar")));
		store.put(job,"runner","instance",0,new byte[]{2},false);
		store.put(job,"runner","instance",1,new byte[0],true);
		jdbc.sql("UPDATE job_artifact SET expires_at=CURRENT_TIMESTAMP-INTERVAL '1 second' WHERE job_id=:id").param("id",job).update();
		assertNull(store.open(run,job));
	}
}
