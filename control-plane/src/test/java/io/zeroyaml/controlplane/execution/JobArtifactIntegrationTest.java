package io.zeroyaml.controlplane.execution;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.jdbc.test.autoconfigure.JdbcTest;
import org.springframework.boot.jdbc.test.autoconfigure.AutoConfigureTestDatabase;
import org.springframework.boot.testcontainers.context.ImportTestcontainers;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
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
@JdbcTest
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@ImportTestcontainers(PostgresTestContainer.class)
@Transactional(propagation = Propagation.NOT_SUPPORTED)
class JobArtifactIntegrationTest {
    @Autowired JdbcClient jdbc;
    @Autowired PlatformTransactionManager transactions;
    @TempDir Path directory;
    UUID job;
    long run;
    JobArtifactStore store;

    @BeforeEach void setup() throws Exception {
        jdbc.sql("DELETE FROM job_artifact").update();
        job=UUID.randomUUID();
        run=jdbc.sql("INSERT INTO pipeline_run(pipeline_id,repository_location,revision,created_at) VALUES (:id,'https://example.test/repo','abc',CURRENT_TIMESTAMP) RETURNING id")
                .param("id",UUID.randomUUID()).query(Long.class).single();
        jdbc.sql("INSERT INTO job(id,pipeline_run_id,step_name,step_position,repository_location,revision,command_json,working_directory,status,created_at,queued_at,runner_id,runner_instance_id,step_dependencies) VALUES (:id,:run,'build',1,'https://example.test/repo','abc','[\"true\"]','.', 'QUEUED',CURRENT_TIMESTAMP,CURRENT_TIMESTAMP,'runner','instance','[]')")
                .param("id",job).param("run",run).update();
        store=new JobArtifactStore(jdbc,transactions,directory.toString(),8,12,604800);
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
            store=new JobArtifactStore(jdbc,transactions,directory.toString(),8,12,604800);
            assertNull(store.open(run+1,job));
            var properties=new ServerProperties(); var ssl=new Ssl(); ssl.setEnabled(true); properties.setSsl(ssl);
            properties.setForwardHeadersStrategy(ServerProperties.ForwardHeadersStrategy.NONE);
            String token="test-artifact-read-token-000000000001";
            var mvc=MockMvcBuilders.standaloneSetup(new JobArtifactReadController(store,new JobLogReadProperties(token),properties)).build();
            String path="/api/v1/pipeline-runs/"+run+"/jobs/"+job+"/artifacts";
            mvc.perform(get(path).secure(true).header("Authorization","Bearer "+token))
                .andExpect(status().isOk()).andExpect(content().bytes(data))
                .andExpect(header().string("Content-Disposition","attachment; filename=artifacts.tar"));
            mvc.perform(get(path).secure(true)).andExpect(status().isUnauthorized());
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
        store.put(job,"runner","instance",0,new byte[8],false);
        java.nio.file.Files.write(directory.resolve(job+".tar"),new byte[]{99},java.nio.file.StandardOpenOption.APPEND);
        store.reap();
        assertEquals(8,java.nio.file.Files.size(directory.resolve(job+".tar")));
        var other=UUID.randomUUID();
        jdbc.sql("INSERT INTO job(id,pipeline_run_id,step_name,step_position,repository_location,revision,command_json,working_directory,status,created_at,queued_at,runner_id,runner_instance_id,step_dependencies) VALUES (:id,:run,'other',2,'https://example.test/repo','abc','[\"true\"]','.', 'QUEUED',CURRENT_TIMESTAMP,CURRENT_TIMESTAMP,'runner','instance','[]')")
                .param("id",other).param("run",run).update();
        store.put(other,"runner","instance",0,new byte[3],false);
        java.nio.file.Files.write(directory.resolve(job+".tar"),new byte[2],java.nio.file.StandardOpenOption.APPEND);
        assertEquals(Status.Code.RESOURCE_EXHAUSTED,assertThrows(StatusRuntimeException.class,()->store.put(other,"runner","instance",3,new byte[]{1},false)).getStatus().getCode());
        store.reap();
        store.put(other,"runner","instance",3,new byte[]{1},false);
        assertEquals(Status.Code.RESOURCE_EXHAUSTED,assertThrows(StatusRuntimeException.class,()->store.put(other,"runner","instance",4,new byte[]{1},false)).getStatus().getCode());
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
            assertEquals(1, published.read());
        }
        assertTrue(Files.exists(orphan), "Download admission must not reconcile unrelated files");
        store.reap();
        assertFalse(Files.exists(orphan));
        assertEquals(1, Files.size(directory.resolve(second+".tar")));
        assertEquals(1, Files.size(directory.resolve(third+".tar")));
    }

    private UUID addRunnerJob(int position) {
        var id = UUID.randomUUID();
        jdbc.sql("INSERT INTO job(id,pipeline_run_id,step_name,step_position,repository_location,revision,command_json,working_directory,status,created_at,queued_at,runner_id,runner_instance_id,step_dependencies) VALUES (:id,:run,:step,:position,'https://example.test/repo','abc','[\"true\"]','.', 'QUEUED',CURRENT_TIMESTAMP,CURRENT_TIMESTAMP,'runner','instance','[]')")
                .param("id", id).param("run", run).param("step", "upload-"+position).param("position", position).update();
        return id;
    }

    private Void startUpload(UUID id, CountDownLatch ready, CountDownLatch start) throws InterruptedException {
        ready.countDown();
        assertTrue(start.await(5, TimeUnit.SECONDS));
        store.put(id, "runner", "instance", 0, new byte[]{2}, false);
        return null;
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
        var otherReplica=new JobArtifactStore(jdbc,transactions,directory.toString(),8,12,604800);
        var first=store.open(run,job);
        var second=store.open(run,job);
        try {
            jdbc.sql("UPDATE job_artifact SET expires_at=CURRENT_TIMESTAMP-INTERVAL '1 second' WHERE job_id=:id").param("id",job).update();
            otherReplica.reap();
            assertEquals(8,java.nio.file.Files.size(directory.resolve(job+".tar")));
            first.close();
            otherReplica.reap();
            assertTrue(java.nio.file.Files.exists(directory.resolve(job+".tar")));
        } finally { first.close(); second.close(); }
        otherReplica.reap();
        assertFalse(java.nio.file.Files.exists(directory.resolve(job+".tar")));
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
        var reader = new JobArtifactStore(jdbc,failingTransactions,directory.toString(),8,12,604800);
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
