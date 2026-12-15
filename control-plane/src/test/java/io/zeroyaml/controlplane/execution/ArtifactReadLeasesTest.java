package io.zeroyaml.controlplane.execution;

import static org.junit.jupiter.api.Assertions.*;

import java.io.InterruptedIOException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import com.sun.nio.file.ExtendedOpenOption;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;

class ArtifactReadLeasesTest {
	@TempDir Path directory;

	@Test
	@EnabledOnOs(OS.LINUX)
	void lockExcludesAnotherJvmUntilLastReaderClosesAndReadersKeepTheirOwnOffset() throws Exception {
		var archive = Files.write(directory.resolve("record.tar"), new byte[] { 10, 20, 30 });
		try (var first = ArtifactReadLeases.open(archive); var second = ArtifactReadLeases.open(archive)) {
			assertEquals(10, first.read());
			assertEquals(10, second.read());
			assertEquals(20, first.read());
			assertFalse(anotherJvmCanReclaim(archive));
			first.close();
			assertFalse(anotherJvmCanReclaim(archive));
			assertArrayEquals(new byte[] { 20, 30 }, second.readAllBytes());
		}
		assertTrue(anotherJvmCanReclaim(archive));
		assertFalse(Files.exists(archive));
	}

	@Test
	@EnabledOnOs(OS.LINUX)
	void interruptedDownloadDoesNotBreakAnotherReaderOrReleaseTheLock() throws Exception {
		var archive = Files.write(directory.resolve("interrupted.tar"), new byte[] { 10, 20, 30 });
		try (var first = ArtifactReadLeases.open(archive); var second = ArtifactReadLeases.open(archive)) {
			assertEquals(10, second.read());
			var read = new FutureTask<>(() -> {
				Thread.currentThread().interrupt();
				assertThrows(InterruptedIOException.class, first::read);
				assertTrue(Thread.currentThread().isInterrupted());
				return null;
			});
			Thread.ofVirtual().start(read);
			read.get(5, TimeUnit.SECONDS);
			first.close();
			assertFalse(anotherJvmCanReclaim(archive));
			assertArrayEquals(new byte[] { 20, 30 }, second.readAllBytes());
		}
		assertTrue(anotherJvmCanReclaim(archive));
	}

	@Test
	@EnabledOnOs(OS.WINDOWS)
	void fileWithoutDeleteSharingIsDeferredWhileOtherFilesCanBeReclaimed() throws Exception {
		var busy = Files.write(directory.resolve("busy.tar"), new byte[] { 1 });
		var idle = Files.write(directory.resolve("idle.tar"), new byte[] { 2 });
		try (var externalReader = FileChannel.open(busy, StandardOpenOption.READ, ExtendedOpenOption.NOSHARE_DELETE)) {
			assertFalse(ArtifactReadLeases.deleteIdle(busy));
			assertTrue(ArtifactReadLeases.deleteIdle(idle));
			assertEquals(1, Files.size(busy));
		}
		assertTrue(ArtifactReadLeases.deleteIdle(busy));
		assertFalse(Files.exists(busy));
	}

	@Test void idleLeaseExpiresWithoutAnotherServletRead() throws Exception {
		var archive = Files.write(directory.resolve("idle.tar"), new byte[]{1,2});
		var time = new java.util.concurrent.atomic.AtomicLong();
		try (var stream = ArtifactReadLeases.open(archive, time::get)) {
			assertFalse(ArtifactReadLeases.deleteIdle(archive));
			time.set(ArtifactReadLeases.MAX_IDLE.toNanos());
			ArtifactReadLeases.expireDownloads();
			assertTrue(ArtifactReadLeases.deleteIdle(archive));
			assertThrows(java.io.IOException.class, stream::read);
		}
	}

	@Test void totalLeaseExpiresDespiteContinuingProgress() throws Exception {
		var archive = Files.write(directory.resolve("slow.tar"), new byte[20]);
		var time = new java.util.concurrent.atomic.AtomicLong();
		try (var stream = ArtifactReadLeases.open(archive,time::get)) {
			for (int i=0;i<14;i++) {
				time.addAndGet(java.time.Duration.ofSeconds(20).toNanos());
				assertEquals(0,stream.read());
			}
			time.set(ArtifactReadLeases.MAX_DOWNLOAD.toNanos());
			ArtifactReadLeases.expireDownloads();
			assertTrue(ArtifactReadLeases.deleteIdle(archive));
			assertThrows(java.io.IOException.class,stream::read);
		}
	}

	private static boolean anotherJvmCanReclaim(Path archive) throws Exception {
		String classpath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
		var child = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
				"-cp", classpath, ReclaimProbe.class.getName(), archive.toString()).start();
		try {
			assertTrue(child.waitFor(10, TimeUnit.SECONDS), "Reclamation subprocess did not finish");
			int result = child.exitValue();
			assertTrue(result == 0 || result == 3, () -> "Unexpected probe exit " + result);
			return result == 0;
		} finally {
			if (child.isAlive()) { child.destroyForcibly(); }
		}
	}

	public static final class ReclaimProbe {
		public static void main(String[] args) throws Exception {
			System.exit(ArtifactReadLeases.deleteIdle(Path.of(args[0])) ? 0 : 3);
		}
	}
}
