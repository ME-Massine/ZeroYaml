package io.zeroyaml.controlplane.execution;

import java.util.UUID;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import io.zeroyaml.contracts.runner.v1.JobArtifactServiceGrpc;
import io.zeroyaml.contracts.runner.v1.PutArtifactRequest;
import io.zeroyaml.contracts.runner.v1.PutArtifactResponse;

/** Accepts bounded chunks only from the certificate identity assigned by dispatch. */
class GrpcJobArtifactService extends JobArtifactServiceGrpc.JobArtifactServiceImplBase {
    private static final Status UPLOAD_BUSY = Status.ABORTED.withDescription("Artifact admission busy before write");
    private final JobArtifactStore store;
    private final java.util.concurrent.Semaphore admission = new java.util.concurrent.Semaphore(1);
    GrpcJobArtifactService(JobArtifactStore store) { this.store = store; }
    @Override
    public void putArtifact(PutArtifactRequest request, StreamObserver<PutArtifactResponse> response) {
        // Never let artifact lock waiters occupy all eight output workers.
        if (!admission.tryAcquire()) { response.onError(UPLOAD_BUSY.asRuntimeException()); return; }
        try {
            if (!request.getRunnerId().equals(JobLogAuthentication.RUNNER_ID.get()) || request.getInstanceId().length()>256) {
                throw Status.PERMISSION_DENIED.asRuntimeException();
            }
            store.put(UUID.fromString(request.getJobId()), request.getRunnerId(), request.getInstanceId(),
                    request.getOffset(), request.getContent().toByteArray(), request.getComplete());
            response.onNext(PutArtifactResponse.getDefaultInstance());
            response.onCompleted();
        } catch (IllegalArgumentException exception) { response.onError(Status.INVALID_ARGUMENT.asRuntimeException()); }
        catch (StatusRuntimeException exception) {
            response.onError(exception.getStatus().getCode() == Status.Code.ABORTED
                    ? Status.INTERNAL.asRuntimeException() : exception);
        }
        catch (RuntimeException exception) { response.onError(Status.INTERNAL.asRuntimeException()); }
        finally { admission.release(); }
    }
}
