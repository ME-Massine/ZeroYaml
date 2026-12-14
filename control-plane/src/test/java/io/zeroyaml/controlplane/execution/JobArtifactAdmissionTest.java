package io.zeroyaml.controlplane.execution;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import io.grpc.Context;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import io.zeroyaml.contracts.runner.v1.*;

/** A blocked filesystem operation admits no additional artifact worker. */
class JobArtifactAdmissionTest {
	@Test void rejectsConcurrentUploadsAndReleasesAdmissionAfterFailure() throws Exception {
		var entered = new CountDownLatch(1);
		var release = new CountDownLatch(1);
		var store = mock(JobArtifactStore.class);
		doAnswer(call -> {
			entered.countDown();
			if (!release.await(5,TimeUnit.SECONDS)) { throw new IllegalStateException("test release missing"); }
			throw Status.INTERNAL.asRuntimeException();
		}).when(store).put(any(),anyString(),anyString(),anyLong(),any(),anyBoolean());
		var service = new GrpcJobArtifactService(store);
		var request = PutArtifactRequest.newBuilder().setJobId(UUID.randomUUID().toString())
				.setRunnerId("runner").setInstanceId("instance").build();
		var context = Context.current().withValue(JobLogAuthentication.RUNNER_ID,"runner");
		var first = new Reply();
		var worker = new Thread(() -> context.run(() -> service.putArtifact(request,first)));
		worker.start();
		try {
			assertTrue(entered.await(5,TimeUnit.SECONDS));
			var busy = new Reply();
			context.run(() -> service.putArtifact(request,busy));
			assertEquals(Status.Code.ABORTED,Status.fromThrowable(busy.error.get()).getCode());
			verify(store,times(1)).put(any(),anyString(),anyString(),anyLong(),any(),anyBoolean());
		} finally { release.countDown(); worker.join(5000); }
		assertFalse(worker.isAlive());
		reset(store);
		var recovered = new Reply();
		context.run(() -> service.putArtifact(request,recovered));
		assertNull(recovered.error.get());
		assertTrue(recovered.completed);
	}
	@Test void onlyTypedPreWriteContentionIsRetryable() {
		var store = mock(JobArtifactStore.class);
		doThrow(new JobArtifactStore.UploadBusy(), Status.ABORTED.asRuntimeException())
				.when(store).put(any(), anyString(), anyString(), anyLong(), any(), anyBoolean());
		var service = new GrpcJobArtifactService(store);
		var request = PutArtifactRequest.newBuilder().setJobId(UUID.randomUUID().toString())
				.setRunnerId("runner").setInstanceId("instance").build();
		var runner = Context.current().withValue(JobLogAuthentication.RUNNER_ID, "runner");
		var preWrite = new Reply();
		runner.run(() -> service.putArtifact(request, preWrite));
		assertEquals(Status.Code.ABORTED, Status.fromThrowable(preWrite.error.get()).getCode());

		var ambiguous = new Reply();
		runner.run(() -> service.putArtifact(request, ambiguous));
		assertEquals(Status.Code.INTERNAL, Status.fromThrowable(ambiguous.error.get()).getCode());
	}

	private static class Reply implements StreamObserver<PutArtifactResponse> {
		final AtomicReference<Throwable> error = new AtomicReference<>();
		boolean completed;
		public void onNext(PutArtifactResponse value) { }
		public void onError(Throwable failure) { error.set(failure); }
		public void onCompleted() { completed=true; }
	}
}
