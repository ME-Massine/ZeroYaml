package io.zeroyaml.controlplane.execution;

import java.util.UUID;
import java.util.concurrent.Semaphore;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import io.zeroyaml.contracts.runner.v1.JobArtifactServiceGrpc;
import io.zeroyaml.contracts.runner.v1.PutArtifactRequest;
import io.zeroyaml.contracts.runner.v1.PutArtifactResponse;

/** Accepts bounded chunks only from the certificate identity assigned by dispatch. */
class GrpcJobArtifactService extends JobArtifactServiceGrpc.JobArtifactServiceImplBase {
    private static final Logger log = LoggerFactory.getLogger(GrpcJobArtifactService.class);
    private static final Status UPLOAD_BUSY = Status.ABORTED.withDescription("Artifact admission busy before write");
    private final JobArtifactStore store;
    private final Semaphore admission = new Semaphore(1);

    GrpcJobArtifactService(JobArtifactStore store) { this.store = store; }

    @Override
    public void putArtifact(PutArtifactRequest request, StreamObserver<PutArtifactResponse> response) {
        // Never let artifact lock waiters occupy all eight output workers.
        if (!admission.tryAcquire()) { response.onError(UPLOAD_BUSY.asRuntimeException()); return; }
        try {
            if (!request.getRunnerId().equals(JobLogAuthentication.RUNNER_ID.get()) || request.getInstanceId().length() > 256) {
                response.onError(Status.PERMISSION_DENIED.asRuntimeException());
                return;
            }
            UUID job;
            try {
                job = UUID.fromString(request.getJobId());
            } catch (IllegalArgumentException invalidJob) {
                response.onError(Status.INVALID_ARGUMENT.asRuntimeException());
                return;
            }
            try {
                store.put(job, request.getRunnerId(), request.getInstanceId(),
                        request.getOffset(), request.getContent().toByteArray(), request.getComplete());
            } catch (StatusRuntimeException failure) {
                var code = failure.getStatus().getCode();
                if (code == Status.Code.INTERNAL || code == Status.Code.ABORTED) {
                    log.warn("Artifact upload failed for job {}", job, failure);
                    response.onError(Status.INTERNAL.withDescription("Artifact upload failed").asRuntimeException());
                } else {
                    response.onError(failure);
                }
                return;
            } catch (RuntimeException failure) {
                log.warn("Artifact upload failed for job {}", job, failure);
                response.onError(Status.INTERNAL.withDescription("Artifact upload failed").asRuntimeException());
                return;
            }
            response.onNext(PutArtifactResponse.getDefaultInstance());
            response.onCompleted();
        } finally {
            admission.release();
        }
    }
}
