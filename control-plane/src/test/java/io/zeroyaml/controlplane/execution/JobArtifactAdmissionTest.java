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

/** Four blocked artifact workers leave four listener workers available for logs. */
class JobArtifactAdmissionTest {
	@Test void rejectsConcurrentUploadsAndReleasesAdmissionAfterFailure() throws Exception {
		var entered = new CountDownLatch(4);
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
		var workers = java.util.stream.IntStream.range(0,4).mapToObj(i -> new Thread(() -> context.run(() -> service.putArtifact(request,new Reply())))).toList();
		workers.forEach(Thread::start);
		try {
			assertTrue(entered.await(5,TimeUnit.SECONDS));
			var busy = new Reply();
			context.run(() -> service.putArtifact(request,busy));
			assertEquals(Status.Code.ABORTED,Status.fromThrowable(busy.error.get()).getCode());
			verify(store,times(4)).put(any(),anyString(),anyString(),anyLong(),any(),anyBoolean());
		} finally { release.countDown(); for (var worker:workers) { worker.join(5000); } }
		workers.forEach(worker -> assertFalse(worker.isAlive()));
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
