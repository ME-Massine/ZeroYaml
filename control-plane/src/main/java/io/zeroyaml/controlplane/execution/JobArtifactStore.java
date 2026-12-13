package io.zeroyaml.controlplane.execution;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.LinkOption;
import java.io.RandomAccessFile;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import io.grpc.Status;

/** Persistent opaque bundles. A database lock serializes filesystem accounting across requests.
 * The configured directory must be private to this service and shared by all its replicas.
 * Incomplete uploads expire too; neither retries nor downloads extend retention.
 */
@Component
class JobArtifactStore {
    private final JdbcClient jdbc;
    private final TransactionTemplate transaction;
    private final Path root;
    private final long maxJob;
    private final long maxTotal;
    private final long retentionSeconds;

    JobArtifactStore(JdbcClient jdbc, PlatformTransactionManager transactions,
            @Value("${zeroyaml.artifacts.directory:}") String directory,
            @Value("${zeroyaml.artifacts.max-job-bytes:104857600}") long maxJob,
            @Value("${zeroyaml.artifacts.max-total-bytes:1073741824}") long maxTotal,
            @Value("${zeroyaml.artifacts.retention-seconds:604800}") long retentionSeconds) throws IOException {
        this.jdbc = jdbc;
        this.transaction = new TransactionTemplate(transactions);
        var configuredRoot = directory.isBlank() ? null : Path.of(directory).toAbsolutePath().normalize();
        this.maxJob = maxJob;
        this.maxTotal = maxTotal;
        this.retentionSeconds = retentionSeconds;
        if (maxJob < 1 || maxTotal < maxJob || retentionSeconds < 1) {
            throw new IllegalStateException("Artifact limits must be positive; total must cover one Job");
        }
        if (configuredRoot != null) {
            Files.createDirectories(configuredRoot);
            if (Files.isSymbolicLink(configuredRoot) || !Files.isWritable(configuredRoot)) {
                throw new IllegalStateException("Artifact directory must be a writable private directory");
            }
        }
        this.root = configuredRoot == null ? null : configuredRoot.toRealPath();
    }

    boolean enabled() { return root != null; }

    void put(UUID job, String runner, String instance, long offset, byte[] content, boolean complete) {
        if (!enabled()) { throw Status.UNIMPLEMENTED.asRuntimeException(); }
        if (offset < 0 || content.length > 65536 || (complete && content.length != 0)
                || (!complete && content.length == 0)) { throw Status.INVALID_ARGUMENT.asRuntimeException(); }
        transaction.executeWithoutResult(tx -> {
            lock();
            if (offset == 0) { expire(); }
            var owner = jdbc.sql("SELECT pipeline_run_id, runner_id, runner_instance_id, status FROM job WHERE id = :id")
                    .param("id", job).query((rs, n) -> new Owner(rs.getObject(1, Long.class), rs.getString(2), rs.getString(3), rs.getString(4)))
                    .optional().orElseThrow(() -> Status.NOT_FOUND.asRuntimeException());
            if (!java.util.Set.of("QUEUED", "RUNNING").contains(owner.status()) || owner.run() == null || !runner.equals(owner.runner()) || !instance.equals(owner.instance())) {
                throw Status.PERMISSION_DENIED.asRuntimeException();
            }
            var existing = jdbc.sql("SELECT size_bytes, complete FROM job_artifact WHERE job_id = :id AND expires_at > CURRENT_TIMESTAMP")
                    .param("id", job).query((rs,n) -> new Upload(rs.getLong(1), rs.getBoolean(2))).optional();
            if (existing.isEmpty()) {
                if (offset != 0 || complete) { throw Status.FAILED_PRECONDITION.asRuntimeException(); }
                long count = jdbc.sql("SELECT COUNT(*) FROM job_artifact").query(Long.class).single();
                if (count >= 1024) { throw Status.RESOURCE_EXHAUSTED.asRuntimeException(); }
                jdbc.sql("INSERT INTO job_artifact(job_id, run_id, size_bytes, complete, expires_at) VALUES (:id,:run,0,false,:expiry)")
                        .param("id",job).param("run",owner.run())
                        .param("expiry",java.sql.Timestamp.from(Instant.now().plusSeconds(retentionSeconds))).update();
            }
            var upload = existing.orElse(new Upload(0, false));
            if (upload.complete() || upload.size() != offset) { throw Status.FAILED_PRECONDITION.asRuntimeException(); }
            long total = physicalBytes();
            try {
                // Rewriting an uncommitted tail does not allocate those bytes twice.
                if (Files.exists(path(job), LinkOption.NOFOLLOW_LINKS)) {
                    total -= Math.max(0, Files.size(path(job)) - offset);
                }
            } catch (IOException exception) { throw Status.INTERNAL.asRuntimeException(); }
            if (offset > maxJob - content.length || total > maxTotal - content.length) {
                throw Status.RESOURCE_EXHAUSTED.asRuntimeException();
            }
            var path = path(job);
            try {
                // A rolled-back append is truncated on the next request. Never expose staging bytes.
                if (Files.isSymbolicLink(path)) { throw new IOException("invalid artifact path"); }
                try (var file = new RandomAccessFile(path.toFile(), "rw")) {
                    if (file.length() < offset) { throw new IOException("artifact bytes missing"); }
                    file.setLength(offset);
                    file.seek(offset);
                    file.write(content);
                    file.getFD().sync();
                }
            } catch (IOException exception) { throw Status.INTERNAL.withDescription("Artifact storage unavailable").asRuntimeException(); }
            jdbc.sql("UPDATE job_artifact SET size_bytes=:size, complete=:complete, last_activity_at=CURRENT_TIMESTAMP WHERE job_id=:id")
                    .param("size", offset + content.length).param("complete",complete).param("id",job).update();
        });
    }

    InputStream open(long run, UUID job) {
        if (!enabled()) { return null; }
        var opened = new AtomicReference<InputStream>();
        try {
            return transaction.execute(tx -> {
                lock();
                expire();
                var found = jdbc.sql("SELECT COUNT(*) FROM job_artifact WHERE job_id=:id AND run_id=:run AND complete=true AND expires_at>CURRENT_TIMESTAMP")
                        .param("id",job).param("run",run).query(Long.class).single();
                if (found == 0) { return null; }
                try {
                    var stream = ArtifactReadLeases.open(path(job));
                    opened.set(stream);
                    return stream;
                } catch (IOException exception) {
                    throw Status.INTERNAL.withDescription("Artifact storage unavailable").asRuntimeException();
                }
            });
        } catch (RuntimeException | Error failure) {
            // The controller cannot close a stream it never received if commit fails.
            var stream = opened.get();
            if (stream != null) {
                try { stream.close(); }
                catch (IOException closeFailure) { failure.addSuppressed(closeFailure); }
            }
            throw failure;
        }
    }

    private void lock() {
        jdbc.sql("SELECT pg_advisory_xact_lock(178178)").query(rs -> { rs.next(); return 0; });
    }

    /** Periodic reclamation also runs when no uploads or downloads arrive. */
    void reap() {
        if (enabled()) { transaction.executeWithoutResult(tx -> { lock(); expire(); }); }
    }

    private void expire() {
        // Reconcile append-before-commit crashes and rolled-back first chunks.
        try (var files = Files.newDirectoryStream(root, "*.tar")) {
            for (var file : files) {
                UUID id;
                try { id = UUID.fromString(file.getFileName().toString().replace(".tar", "")); }
                catch (IllegalArgumentException ignored) { continue; }
                var stored = jdbc.sql("SELECT size_bytes, complete FROM job_artifact WHERE job_id=:id")
                        .param("id",id).query((rs,n) -> new Upload(rs.getLong(1), rs.getBoolean(2))).optional();
                if (stored.isEmpty()) { ArtifactReadLeases.deleteIdle(file); }
                // Only staged uploads can have uncommitted bytes. Never open a second
                // descriptor for a published archive that this JVM could be serving.
                else if (!stored.get().complete() && !Files.isSymbolicLink(file) && Files.size(file) > stored.get().size()) {
                    try (var data = new RandomAccessFile(file.toFile(), "rw")) { data.setLength(stored.get().size()); }
                }
            }
        } catch (IOException exception) { throw Status.INTERNAL.withDescription("Artifact recovery unavailable").asRuntimeException(); }
        var expired = jdbc.sql("SELECT job_id FROM job_artifact WHERE expires_at<=CURRENT_TIMESTAMP OR (complete=false AND last_activity_at<CURRENT_TIMESTAMP-INTERVAL '5 minutes')")
                .query(UUID.class).list();
        for (var id : expired) {
            try { if (!ArtifactReadLeases.deleteIdle(path(id))) { continue; } }
            catch (IOException exception) { throw Status.INTERNAL.withDescription("Artifact cleanup unavailable").asRuntimeException(); }
            jdbc.sql("DELETE FROM job_artifact WHERE job_id=:id").param("id",id).update();
        }
    }

    private long physicalBytes() {
        long total = 0;
        try (var files = Files.newDirectoryStream(root, "*.tar")) {
            for (var file : files) {
                if (!Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS)) { throw new IOException("invalid archive file"); }
                total = Math.addExact(total, Files.size(file));
            }
        } catch (IOException | ArithmeticException exception) {
            throw Status.INTERNAL.withDescription("Artifact accounting unavailable").asRuntimeException();
        }
        return total;
    }

    private Path path(UUID id) { return root.resolve(id + ".tar"); }
    private record Upload(long size, boolean complete) { }
    private record Owner(Long run, String runner, String instance, String status) { }
}
