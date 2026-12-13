package io.zeroyaml.controlplane.execution;

import java.io.IOException;
import java.io.InputStream;
import java.io.InterruptedIOException;
import java.io.RandomAccessFile;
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
                // The private archive directory and the database accounting lock exclude
                // concurrent replacement by the service. Never open non-archive entries.
                if (!Files.isRegularFile(archive, LinkOption.NOFOLLOW_LINKS)) {
                    throw new IOException("Invalid artifact path");
                }
                var file = new RandomAccessFile(archive.toFile(), "r");
                try {
                    // On POSIX, closing any descriptor for this inode can drop its lock.
                    // Use the owning file for I/O, not the interruptible locking channel.
                    file.getChannel().lock(0, Long.MAX_VALUE, true);
                    lease = new Lease(file);
                    readers.put(archive, lease);
                } catch (IOException | RuntimeException | Error failure) {
                    try { file.close(); }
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
        final RandomAccessFile file;
        int count;

        Lease(RandomAccessFile file) {
            this.file = file;
        }

        synchronized int read(long position, byte[] bytes, int offset, int length) throws IOException {
            if (Thread.currentThread().isInterrupted()) {
                throw new InterruptedIOException("Artifact download was interrupted");
            }
            // Each reader owns its offset; protect only the shared descriptor's seek/read.
            file.seek(position);
            return file.read(bytes, offset, length);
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
            int read = lease.read(position, bytes, offset, length);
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
                    lease.file.close();
                }
            }
        }
    }
}
