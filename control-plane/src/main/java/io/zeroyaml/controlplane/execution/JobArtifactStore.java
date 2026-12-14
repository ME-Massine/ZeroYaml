package io.zeroyaml.controlplane.execution;

import java.io.IOException;
import java.io.InputStream;
import java.io.RandomAccessFile;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.PosixFileAttributeView;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicReference;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataAccessException;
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
    private static final Logger log = LoggerFactory.getLogger(JobArtifactStore.class);
    private static final int BUNDLE_LIMIT = 1024;
    private static final int CHUNK_BYTES = 64 * 1024;
    private static final long RESERVATION_BYTES = 1024 * 1024;
    private static final Set<PosixFilePermission> PRIVATE_MODE = PosixFilePermissions.fromString("rwx------");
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
        this.root = configuredRoot == null ? null : privateRoot(configuredRoot);
    }

    private static Path privateRoot(Path directory) throws IOException {
        var ancestor = directory;
        while (Files.notExists(ancestor, LinkOption.NOFOLLOW_LINKS)) {
            ancestor = ancestor.getParent();
        }
        if (!Files.getFileStore(ancestor).supportsFileAttributeView(PosixFileAttributeView.class)) {
            throw new IllegalStateException("Artifact storage requires a POSIX filesystem with directory sync");
        }
        Files.createDirectories(directory, PosixFilePermissions.asFileAttribute(PRIVATE_MODE));
        if (!Files.isDirectory(directory, LinkOption.NOFOLLOW_LINKS) || !Files.isWritable(directory)
                || !PRIVATE_MODE.containsAll(Files.getPosixFilePermissions(directory, LinkOption.NOFOLLOW_LINKS))) {
            throw new IllegalStateException("Artifact directory must be writable and private (mode 0700)");
        }
        // Make newly created path components durable, not just their contents.
        for (var path = directory; !path.equals(ancestor); path = path.getParent()) {
            forceDirectory(path.getParent());
        }
        return directory.toRealPath();
    }

    void syncDirectory(Path directory) throws IOException {
        forceDirectory(directory);
    }

    private static void forceDirectory(Path directory) throws IOException {
        try (var channel = FileChannel.open(directory, StandardOpenOption.READ)) {
            channel.force(true);
        }
    }

    boolean enabled() { return root != null; }

    void put(UUID job, String runner, String instance, long offset, byte[] content, boolean complete) {
        if (!enabled()) { throw Status.UNIMPLEMENTED.asRuntimeException(); }
        if (offset < 0 || content.length > CHUNK_BYTES || (complete && content.length != 0)
                || (!complete && content.length == 0)) { throw Status.INVALID_ARGUMENT.asRuntimeException(); }
        transaction.executeWithoutResult(tx -> {
            lock();
            var state = uploadState(job);
            if (!state.initialized()) {
                throw Status.UNAVAILABLE.withDescription("Artifact quota inventory is not ready").asRuntimeException();
            }
            var owner = state.owner();
            if (owner == null) { throw Status.NOT_FOUND.asRuntimeException(); }
            if (!Set.of("QUEUED", "RUNNING").contains(owner.status()) || owner.run() == null || !runner.equals(owner.runner()) || !instance.equals(owner.instance())) {
                throw Status.PERMISSION_DENIED.asRuntimeException();
            }
            var upload = state.artifact();
            boolean first = upload == null;
            if (first) {
                if (offset != 0 || complete) { throw Status.FAILED_PRECONDITION.asRuntimeException(); }
                long count = jdbc.sql("SELECT COUNT(*) FROM job_artifact").query(Long.class).single();
                if (count >= BUNDLE_LIMIT) {
                    throw Status.RESOURCE_EXHAUSTED.withDescription("Artifact bundle count limit reached").asRuntimeException();
                }
            } else if (upload.expired() || upload.complete() || upload.size() != offset) {
                throw Status.FAILED_PRECONDITION.asRuntimeException();
            }
            if (offset > maxJob - content.length) {
                throw Status.RESOURCE_EXHAUSTED.withDescription("Job artifact byte quota exceeded").asRuntimeException();
            }
            long nextBytes = offset + content.length;
            long priorCharge = state.charge();
            long capacity = maxTotal - (state.usedBytes() - priorCharge);
            if (nextBytes > capacity) {
                throw Status.RESOURCE_EXHAUSTED.withDescription("Aggregate artifact byte quota exceeded").asRuntimeException();
            }
            long reservedBytes = nextBytes <= priorCharge ? priorCharge
                    : content.length == CHUNK_BYTES
                            ? nextBytes + Math.min(RESERVATION_BYTES - CHUNK_BYTES, Math.min(maxJob, capacity) - nextBytes)
                            : nextBytes;
            if (first || reservedBytes > priorCharge) {
                // Durably reserve capacity before touching disk, amortizing the separate
                // transaction across full chunks. Initial metadata commits in the same
                // transaction; its FK locks cannot span fsync.
                quotaReservation.executeWithoutResult(tx2 -> {
                    if (first) {
                        jdbc.sql("INSERT INTO job_artifact(job_id, run_id, size_bytes, complete, expires_at) VALUES (:id,:run,0,false,:expiry)")
                                .param("id", job).param("run", owner.run())
                                .param("expiry", java.sql.Timestamp.from(Instant.now().plusSeconds(retentionSeconds))).update();
                    }
                    quota.setCharge(job, priorCharge, reservedBytes);
                });
            }
            var path = path(job);
            try {
                // A rolled-back append is truncated on the next request. Never expose staging bytes.
                if (Files.isSymbolicLink(path) || ((offset > 0 || complete) && !Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS))) {
                    throw new IOException("Invalid or missing artifact path");
                }
                try (var file = new RandomAccessFile(path.toFile(), "rw")) {
                    if (file.length() < offset) { throw new IOException("artifact bytes missing"); }
                    if (file.length() != offset) { file.setLength(offset); }
                    if (!complete) {
                        file.seek(offset);
                        file.write(content);
                    }
                    file.getFD().sync();
                }
                // File sync alone does not guarantee the archive's name survives a crash.
                if (complete) { syncDirectory(root); }
            } catch (IOException exception) {
                throw Status.INTERNAL.withDescription("Artifact storage unavailable").withCause(exception).asRuntimeException();
            }
            int updated = jdbc.sql("UPDATE job_artifact SET size_bytes=:size, complete=:complete, last_activity_at=CURRENT_TIMESTAMP WHERE job_id=:id")
                    .param("size", nextBytes).param("complete",complete).param("id",job).update();
            if (updated == 0) {
                // A deleted job can cascade its staging metadata during the append.
                // Keep the durable charge for the resulting orphan until reclamation.
                throw Status.NOT_FOUND.withDescription("Job artifact staging metadata no longer exists").asRuntimeException();
            }
            // Release unused reservation only with durable publication. An aborted
            // upload keeps its charge until the reaper can verify physical state.
            if (complete) { quota.setCharge(job, reservedBytes, nextBytes); }
        });
    }

    private UploadState uploadState(UUID job) {
        return jdbc.sql("""
                SELECT q.initialized, q.used_bytes, COALESCE(c.size_bytes, 0) AS charge,
                       j.id AS owner_id, j.pipeline_run_id, j.runner_id, j.runner_instance_id, j.status,
                       a.job_id AS artifact_id, a.size_bytes, a.complete,
                       a.expires_at <= CURRENT_TIMESTAMP
                           OR (NOT a.complete AND a.last_activity_at < CURRENT_TIMESTAMP - INTERVAL '5 minutes') AS expired
                FROM job_artifact_disk_quota q
                LEFT JOIN job j ON j.id = :id
                LEFT JOIN job_artifact a ON a.job_id = j.id
                LEFT JOIN job_artifact_disk_charge c ON c.job_id = :id
                WHERE q.singleton
                """).param("id", job).query((rs, n) -> {
                    var owner = rs.getObject("owner_id", UUID.class) == null ? null
                            : new Owner(rs.getObject("pipeline_run_id", Long.class), rs.getString("runner_id"),
                                    rs.getString("runner_instance_id"), rs.getString("status"));
                    var artifact = rs.getObject("artifact_id", UUID.class) == null ? null
                            : new Stored(job, rs.getLong("size_bytes"), rs.getBoolean("complete"), rs.getBoolean("expired"));
                    return new UploadState(rs.getBoolean("initialized"), rs.getLong("used_bytes"),
                            rs.getLong("charge"), owner, artifact);
                }).single();
    }

    InputStream open(long run, UUID job) {
        if (!enabled()) { return null; }
        if (!downloadAdmission.tryAcquire()) { throw new DownloadBusy(); }
        var opened = new AtomicReference<InputStream>();
        try {
            return transaction.execute(tx -> {
                lockForDownload();
                var found = jdbc.sql("SELECT COUNT(*) FROM job_artifact WHERE job_id=:id AND run_id=:run AND complete=true AND expires_at>CURRENT_TIMESTAMP")
                        .param("id",job).param("run",run).query(Long.class).single();
                if (found == 0) { return null; }
                try {
                    var stream = ArtifactReadLeases.open(path(job));
                    opened.set(stream);
                    return stream;
                } catch (IOException exception) {
                    log.warn("Could not open stored artifact for job {}", job, exception);
                    throw Status.INTERNAL.withDescription("Artifact storage unavailable").withCause(exception).asRuntimeException();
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

    private void lockForDownload() {
        // One admitted open per replica may wait briefly between upload chunks.
        jdbc.sql("SET LOCAL lock_timeout = '100ms'").update();
        try {
            lock();
        } catch (DataAccessException exception) {
            if (exception.getMostSpecificCause() instanceof SQLException sql && "55P03".equals(sql.getSQLState())) {
                throw new DownloadBusy();
            }
            throw exception;
        }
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
        var inventory = inventory();
        var physical = inventory.archives();
        transaction.executeWithoutResult(tx -> {
            lock();
            // V10 upgrades charge existing archives before new uploads can write any bytes.
            quota.initialize(physical);
            quota.setUnmanaged(inventory.unmanagedBytes());
        });
        var rows = new HashMap<UUID, Stored>();
        jdbc.sql(STORED).query(JobArtifactStore::stored).list().forEach(row -> rows.put(row.id(), row));
        var charges = quota.charges();
        var candidates = new TreeSet<UUID>();
        for (var entry : physical.entrySet()) {
            var id = entry.getKey();
            var row = rows.remove(id);
            var charged = charges.remove(id);
            long actual = entry.getValue();
            if (row == null || row.expired() || (!row.complete() && actual > row.size())
                    || (charged == null ? 0L : charged) != actual) {
                candidates.add(id);
            }
        }
        // A failed append or a cascaded job deletion can leave a durable charge.
        candidates.addAll(charges.keySet());
        rows.values().stream().filter(Stored::expired).forEach(row -> candidates.add(row.id()));
        for (var candidate : candidates) {
            try {
                reconcile(candidate);
            } catch (RuntimeException failure) {
                // Catch outside the transaction so this item's accounting rolls back
                // without preventing the remaining candidates from being processed.
                log.warn("Artifact cleanup deferred for job {}", candidate, failure);
            }
        }
    }

    private Inventory inventory() {
        var physical = new HashMap<UUID, Long>();
        long unmanaged = 0;
        boolean incomplete = false;
        try (var files = Files.newDirectoryStream(root, "*.tar")) {
            for (var file : files) {
                try {
                    var attrs = Files.readAttributes(file, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
                    if (!attrs.isRegularFile()) {
                        log.warn("Skipping a non-regular entry in the artifact directory");
                        continue;
                    }
                    var name = file.getFileName().toString();
                    var id = managedId(name);
                    if (id == null) {
                        // Leave operator-managed files untouched, but they consume disk.
                        unmanaged = Math.addExact(unmanaged, attrs.size());
                        log.warn("Skipping an unexpected filename in the artifact directory");
                    } else {
                        physical.put(id, attrs.size());
                    }
                } catch (NoSuchFileException alreadyGone) {
                    // Another replica can reclaim the file during inventory.
                } catch (IOException | ArithmeticException failure) {
                    incomplete = true;
                    log.warn("Skipping an unreadable artifact directory entry", failure);
                }
            }
        } catch (IOException exception) {
            throw Status.INTERNAL.withDescription("Artifact inventory unavailable").withCause(exception).asRuntimeException();
        }
        // An unreadable entry may be a regular file. Reserve available capacity
        // conservatively until a later sweep can account for all entries.
        return new Inventory(physical, incomplete ? Math.max(maxTotal, unmanaged) : unmanaged);
    }

    private UUID managedId(String name) {
        try {
            var id = UUID.fromString(name.substring(0, name.length() - 4));
            return path(id).getFileName().toString().equals(name) ? id : null;
        } catch (IllegalArgumentException invalidName) {
            return null;
        }
    }

    private void reconcile(UUID id) {
        transaction.executeWithoutResult(tx -> {
            lock();
            // Uploads and another reaper can change the snapshot before this transaction.
            var row = stored(id);
            var archive = path(id);
            try {
                if (row.isEmpty() || row.get().expired()) {
                    // Validate the entry before attempting deletion; retain existing charge
                    // if this is now a directory, symlink, or otherwise unreadable.
                    physicalSize(archive);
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
                throw Status.INTERNAL.withDescription("Artifact recovery unavailable").withCause(exception).asRuntimeException();
            }
        });
    }

    private static boolean hasUncommittedTail(Path file, Stored row) throws IOException {
        // Never open another descriptor for an archive that could be serving a download.
        return !row.complete() && Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS) && Files.size(file) > row.size();
    }

    private static long physicalSize(Path file) throws IOException {
        try {
            var attrs = Files.readAttributes(file, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
            if (!attrs.isRegularFile()) { throw new IOException("Invalid artifact path"); }
            return attrs.size();
        } catch (NoSuchFileException alreadyGone) {
            return 0;
        }
    }

    private Path path(UUID id) { return root.resolve(id + ".tar"); }
    private record Inventory(Map<UUID, Long> archives, long unmanagedBytes) { }
    private record Stored(UUID id, long size, boolean complete, boolean expired) { }
    private record Owner(Long run, String runner, String instance, String status) { }
    private record UploadState(boolean initialized, long usedBytes, long charge, Owner owner, Stored artifact) { }
}
