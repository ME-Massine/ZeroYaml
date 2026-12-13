package io.zeroyaml.controlplane.execution;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;

class JobArtifactReaperTest {
    @Test
    void schedulingDoesNotWaitForStorageOrStartConcurrentSweeps() throws Exception {
        var store = mock(JobArtifactStore.class);
        var reaper = new JobArtifactReaper(store);
        var entered = new CountDownLatch(1);
        var returned = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var finished = new CountDownLatch(1);
        var sweepThread = new AtomicReference<Thread>();
        when(store.enabled()).thenReturn(true);
        doAnswer(call -> {
            sweepThread.set(Thread.currentThread());
            entered.countDown();
            try { assertTrue(release.await(5, TimeUnit.SECONDS)); }
            finally { finished.countDown(); }
            return null;
        }).when(store).reap();
        var scheduler = Thread.ofPlatform().unstarted(() -> {
            reaper.schedule();
            returned.countDown();
        });
        scheduler.start();
        try {
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            assertTrue(returned.await(5, TimeUnit.SECONDS));
            assertNotSame(scheduler, sweepThread.get());
            reaper.schedule();
            verify(store, times(1)).reap();
        } finally {
            release.countDown();
            scheduler.join(5000);
            try { assertTrue(finished.await(5, TimeUnit.SECONDS)); }
            finally { reaper.stop(); }
        }
    }
}
