package io.zeroyaml.controlplane.execution;

import java.util.Map;
import java.util.UUID;

import org.springframework.jdbc.core.simple.JdbcClient;

/** Persistent aggregate and per-archive charges; callers serialize changes with the accounting lock. */
final class ArtifactDiskQuota {
    private final JdbcClient jdbc;

    ArtifactDiskQuota(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    boolean initialized() {
        return jdbc.sql("SELECT initialized FROM job_artifact_disk_quota WHERE singleton").query(Boolean.class).single();
    }

    long usedBytes() {
        return jdbc.sql("SELECT used_bytes FROM job_artifact_disk_quota WHERE singleton").query(Long.class).single();
    }

    long charge(UUID job) {
        return jdbc.sql("SELECT size_bytes FROM job_artifact_disk_charge WHERE job_id = :job")
                .param("job", job).query(Long.class).optional().orElse(0L);
    }

    Map<UUID, Long> charges() {
        Map<UUID, Long> charges = new java.util.HashMap<>();
        jdbc.sql("SELECT job_id, size_bytes FROM job_artifact_disk_charge").query(row -> {
            while (row.next()) {
                charges.put(row.getObject(1, UUID.class), row.getLong(2));
            }
            return charges;
        });
        return charges;
    }

    void setCharge(UUID job, long previous, long bytes) {
        if (previous == bytes) { return; }
        if (bytes == 0) {
            jdbc.sql("DELETE FROM job_artifact_disk_charge WHERE job_id = :job").param("job", job).update();
        } else {
            jdbc.sql("""
                    INSERT INTO job_artifact_disk_charge(job_id, size_bytes) VALUES (:job, :bytes)
                    ON CONFLICT (job_id) DO UPDATE SET size_bytes = EXCLUDED.size_bytes
                    """).param("job", job).param("bytes", bytes).update();
        }
        jdbc.sql("UPDATE job_artifact_disk_quota SET used_bytes = used_bytes + :delta WHERE singleton")
                .param("delta", bytes - previous).update();
    }

    void setUnmanaged(long bytes) {
        jdbc.sql("""
                UPDATE job_artifact_disk_quota
                SET used_bytes = used_bytes - unmanaged_bytes + :bytes, unmanaged_bytes = :bytes
                WHERE singleton AND unmanaged_bytes <> :bytes
                """).param("bytes", bytes).update();
    }

    void initialize(Map<UUID, Long> physical) {
        if (initialized()) { return; }
        physical.forEach((job, bytes) -> setCharge(job, 0, bytes));
        jdbc.sql("UPDATE job_artifact_disk_quota SET initialized = TRUE WHERE singleton").update();
    }
}
