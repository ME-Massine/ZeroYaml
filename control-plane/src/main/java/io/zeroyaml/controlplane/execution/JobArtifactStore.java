package io.zeroyaml.controlplane.execution;

import java.io.IOException;
import java.io.InputStream;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicReference;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import io.grpc.Status;

/** Persistent opaque bundles. A database lock serializes filesystem accounting across requests.
 * The configured directory must be private to this service and shared by all its replicas.
 * Incomplete uploads expire too; neither retries nor downloads extend retention.
 */
@Component
class JobArtifactStore {
    private final JdbcClient jdbc;
    private final TransactionTemplate transaction;
    private final TransactionTemplate quotaReservation;
    private final ArtifactDiskQuota quota;
    private final Semaphore downloadAdmission = new Semaphore(1);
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
        this.quotaReservation = new TransactionTemplate(transactions);
        this.quotaReservation.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.quota = new ArtifactDiskQuota(jdbc);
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
            if (!quota.initialized()) {
                throw Status.UNAVAILABLE.withDescription("Artifact quota inventory is not ready").asRuntimeException();
            }
            var owner = jdbc.sql("SELECT pipeline_run_id, runner_id, runner_instance_id, status FROM job WHERE id = :id")
                    .param("id", job).query((rs, n) -> new Owner(rs.getObject(1, Long.class), rs.getString(2), rs.getString(3), rs.getString(4)))
                    .optional().orElseThrow(() -> Status.NOT_FOUND.asRuntimeException());
            if (!java.util.Set.of("QUEUED", "RUNNING").contains(owner.status()) || owner.run() == null || !runner.equals(owner.runner()) || !instance.equals(owner.instance())) {
                throw Status.PERMISSION_DENIED.asRuntimeException();
            }
            var existing = stored(job);
            if (existing.isPresent() && existing.get().expired()) {
                throw Status.FAILED_PRECONDITION.asRuntimeException();
            }
            if (existing.isEmpty()) {
                if (offset != 0 || complete) { throw Status.FAILED_PRECONDITION.asRuntimeException(); }
                long count = jdbc.sql("SELECT COUNT(*) FROM job_artifact").query(Long.class).single();
                if (count >= 1024) { throw Status.RESOURCE_EXHAUSTED.asRuntimeException(); }
                jdbc.sql("INSERT INTO job_artifact(job_id, run_id, size_bytes, complete, expires_at) VALUES (:id,:run,0,false,:expiry)")
                        .param("id",job).param("run",owner.run())
                        .param("expiry",java.sql.Timestamp.from(Instant.now().plusSeconds(retentionSeconds))).update();
            }
            var upload = existing.orElse(new Stored(job, 0, false, false));
            if (upload.complete() || upload.size() != offset) { throw Status.FAILED_PRECONDITION.asRuntimeException(); }
            if (offset > maxJob - content.length) { throw Status.RESOURCE_EXHAUSTED.asRuntimeException(); }
            long nextBytes = offset + content.length;
            long priorCharge = quota.charge(job);
            if (quota.usedBytes() - priorCharge > maxTotal - nextBytes) {
                throw Status.RESOURCE_EXHAUSTED.asRuntimeException();
            }
            long reservedBytes = Math.max(priorCharge, nextBytes);
            if (reservedBytes > priorCharge) {
                // Commit the charge before touching disk. The outer transaction keeps the
                // advisory lock, so other replicas cannot spend or reclaim this reservation.
                // This inner transaction must only touch quota rows, never the lock or job row.
                quotaReservation.executeWithoutResult(tx2 -> quota.setCharge(job, priorCharge, reservedBytes));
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
                    .param("size", nextBytes).param("complete",complete).param("id",job).update();
            // Release a replaced tail only after the archive has been synced. If this
            // transaction rolls back, the separate durable reservation remains charged.
            quota.setCharge(job, reservedBytes, nextBytes);
        });
    }

    InputStream open(long run, UUID job) {
        if (!enabled()) { return null; }
        if (!downloadAdmission.tryAcquire()) { throw new DownloadBusy(); }
        var opened = new AtomicReference<InputStream>();
        try {
            return transaction.execute(tx -> {
                if (!jdbc.sql("SELECT pg_try_advisory_xact_lock(178178)").query(Boolean.class).single()) {
                    throw new DownloadBusy();
                }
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
        } finally {
            downloadAdmission.release();
        }
    }

    static final class DownloadBusy extends RuntimeException { }

    private void lock() {
        jdbc.sql("SELECT pg_advisory_xact_lock(178178)").query(rs -> { rs.next(); return 0; });
    }

    private static final String STORED = """
            SELECT job_id, size_bytes, complete, expires_at <= CURRENT_TIMESTAMP
                    OR (NOT complete AND last_activity_at < CURRENT_TIMESTAMP - INTERVAL '5 minutes') AS expired
            FROM job_artifact
            """;

    private Optional<Stored> stored(UUID id) {
        return jdbc.sql(STORED + " WHERE job_id=:id").param("id", id)
                .query(JobArtifactStore::stored).optional();
    }

    private static Stored stored(ResultSet row, int rowNumber) throws SQLException {
        return new Stored(row.getObject(1, UUID.class), row.getLong(2), row.getBoolean(3), row.getBoolean(4));
    }

    /** Inventory is off the request path and does not hold the accounting lock. */
    void reap() {
        if (!enabled()) { return; }
        var physical = inventory();
        if (!quota.initialized()) {
            // V9 upgrades charge existing archives before new uploads can write any bytes.
            transaction.executeWithoutResult(tx -> { lock(); quota.initialize(physical); });
        }
        var rows = new HashMap<UUID, Stored>();
        jdbc.sql(STORED).query(JobArtifactStore::stored).list().forEach(row -> rows.put(row.id(), row));
        var charges = quota.charges();
        for (var entry : physical.entrySet()) {
            var id = entry.getKey();
            var row = rows.remove(id);
            var charged = charges.remove(id);
            long actual = entry.getValue();
            if (row == null || row.expired() || (!row.complete() && actual > row.size())
                    || (charged == null ? 0L : charged) != actual) {
                reconcile(id);
            }
        }
        // A failed first append can have a durable charge but no file or metadata.
        charges.keySet().forEach(this::reconcile);
        rows.values().stream().filter(Stored::expired).filter(row -> !charges.containsKey(row.id()))
                .forEach(row -> reconcile(row.id()));
    }

    private Map<UUID, Long> inventory() {
        var physical = new HashMap<UUID, Long>();
        try (var files = Files.newDirectoryStream(root, "*.tar")) {
            for (var file : files) {
                var name = file.getFileName().toString();
                UUID id;
                try { id = UUID.fromString(name.substring(0, name.length() - 4)); }
                catch (IllegalArgumentException invalidName) { throw new IOException("Invalid artifact name", invalidName); }
                if (!file.equals(path(id))) { throw new IOException("Invalid artifact name"); }
                physical.put(id, physicalSize(file));
            }
        } catch (IOException exception) {
            throw Status.INTERNAL.withDescription("Artifact inventory unavailable").asRuntimeException();
        }
        return physical;
    }

    private void reconcile(UUID id) {
        transaction.executeWithoutResult(tx -> {
            lock();
            // Uploads and another reaper can change the snapshot before this transaction.
            var row = stored(id);
            var archive = path(id);
            try {
                if (row.isEmpty() || row.get().expired()) {
                    if (ArtifactReadLeases.deleteIdle(archive) && row.isPresent()) {
                        jdbc.sql("DELETE FROM job_artifact WHERE job_id=:id").param("id", id).update();
                    }
                } else if (hasUncommittedTail(archive, row.get())) {
                    try (var data = new RandomAccessFile(archive.toFile(), "rw")) {
                        data.setLength(row.get().size());
                        data.getFD().sync();
                    }
                }
                quota.setCharge(id, quota.charge(id), physicalSize(archive));
            } catch (IOException exception) {
                throw Status.INTERNAL.withDescription("Artifact recovery unavailable").asRuntimeException();
            }
        });
    }

    private static boolean hasUncommittedTail(Path file, Stored row) throws IOException {
        // Never open another descriptor for an archive that could be serving a download.
        return !row.complete() && Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS) && Files.size(file) > row.size();
    }

    private static long physicalSize(Path file) throws IOException {
        try {
            var attrs = Files.readAttributes(file, java.nio.file.attribute.BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
            if (!attrs.isRegularFile()) { throw new IOException("Invalid artifact path"); }
            return attrs.size();
        } catch (NoSuchFileException alreadyGone) {
            return 0;
        }
    }

    private Path path(UUID id) { return root.resolve(id + ".tar"); }
    private record Stored(UUID id, long size, boolean complete, boolean expired) { }
    private record Owner(Long run, String runner, String instance, String status) { }
}
