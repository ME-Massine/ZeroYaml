package io.zeroyaml.controlplane.execution;

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.FileSystemException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Shares one locked descriptor per archive in this JVM and coordinates deletion across replicas. */
final class ArtifactReadLeases {
    private static final Logger log = LoggerFactory.getLogger(ArtifactReadLeases.class);
    private static final boolean WINDOWS = System.getProperty("os.name").toLowerCase(Locale.ROOT).startsWith("windows");
    private static final Map<Path, Lease> readers = new HashMap<>();

    private ArtifactReadLeases() { }

    static InputStream open(Path archive) throws IOException {
        synchronized (readers) {
            var lease = readers.get(archive);
            if (lease == null) {
                var channel = FileChannel.open(archive, StandardOpenOption.READ, LinkOption.NOFOLLOW_LINKS);
                try {
                    // POSIX record locks are process-scoped: closing ANY descriptor for this
                    // inode can drop the lock. Readers must use positional reads on this channel.
                    channel.lock(0, Long.MAX_VALUE, true);
                    lease = new Lease(channel);
                    readers.put(archive, lease);
                } catch (IOException | RuntimeException | Error failure) {
                    try { channel.close(); }
                    catch (IOException closeFailure) { failure.addSuppressed(closeFailure); }
                    throw failure;
                }
            }
            lease.count++;
            return new Download(archive, lease);
        }
    }

    /** The caller holds the database accounting lock, so no new replica reader can start. */
    static boolean deleteIdle(Path archive) throws IOException {
        synchronized (readers) {
            if (readers.containsKey(archive)) { return false; }
        }
        try {
            try (var channel = FileChannel.open(archive, StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS);
                    var lease = channel.tryLock()) {
                if (lease == null) { return false; }
            } catch (OverlappingFileLockException busy) {
                return false;
            }
            Files.deleteIfExists(archive);
            return true;
        } catch (NoSuchFileException alreadyGone) {
            return true;
        } catch (FileSystemException unavailable) {
            if (!WINDOWS) { throw unavailable; }
            // Windows can reject opening or unlinking a busy archive with a provider-specific
            // sharing error. Keep its file and row charged and retry on a later sweep.
            log.warn("Artifact deletion deferred for {}", archive.getFileName());
            return false;
        }
    }

    private static final class Lease {
        final FileChannel channel;
        int count;

        Lease(FileChannel channel) {
            this.channel = channel;
        }
    }

    private static final class Download extends InputStream {
        private final Path archive;
        private final Lease lease;
        private long position;
        private boolean closed;

        Download(Path archive, Lease lease) {
            this.archive = archive;
            this.lease = lease;
        }

        @Override
        public int read() throws IOException {
            var one = new byte[1];
            return read(one, 0, 1) < 0 ? -1 : Byte.toUnsignedInt(one[0]);
        }

        @Override
        public synchronized int read(byte[] bytes, int offset, int length) throws IOException {
            Objects.checkFromIndexSize(offset, length, bytes.length);
            if (closed) { throw new IOException("Artifact download is closed"); }
            if (length == 0) { return 0; }
            int read = lease.channel.read(ByteBuffer.wrap(bytes, offset, length), position);
            if (read > 0) { position += read; }
            return read;
        }

        @Override
        public synchronized void close() throws IOException {
            if (closed) { return; }
            closed = true;
            synchronized (readers) {
                if (--lease.count == 0) {
                    readers.remove(archive);
                    lease.channel.close();
                }
            }
        }
    }
}
