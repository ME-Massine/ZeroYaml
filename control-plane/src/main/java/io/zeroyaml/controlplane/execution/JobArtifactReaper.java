package io.zeroyaml.controlplane.execution;

import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** Reclaims artifacts without blocking the shared pipeline scheduler or queuing overlapping sweeps. */
@Component
class JobArtifactReaper {
    private static final Logger log = LoggerFactory.getLogger(JobArtifactReaper.class);
    private final JobArtifactStore store;
    private final ThreadPoolExecutor worker = new ThreadPoolExecutor(
            1, 1, 0, TimeUnit.SECONDS, new SynchronousQueue<>(),
            Thread.ofPlatform().daemon().name("job-artifact-reaper").factory());

    JobArtifactReaper(JobArtifactStore store) {
        this.store = store;
    }

    @Scheduled(fixedDelay = 60000)
    void schedule() {
        if (!store.enabled()) { return; }
        try {
            worker.execute(() -> {
                try { store.reap(); }
                catch (RuntimeException failure) { log.error("Artifact reclamation failed", failure); }
            });
        } catch (RejectedExecutionException busyOrStopping) {
            // No queue: an active sweep can finish; the next scheduled tick tries again.
        }
    }

    @PreDestroy
    void stop() {
        worker.shutdownNow();
    }
}
