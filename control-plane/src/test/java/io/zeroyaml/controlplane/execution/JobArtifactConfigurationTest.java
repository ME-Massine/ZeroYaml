package io.zeroyaml.controlplane.execution;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;

import java.nio.file.Files;
import java.nio.file.Path;

import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;

class JobArtifactConfigurationTest {
	private final JdbcClient jdbc = mock(JdbcClient.class);
	private final PlatformTransactionManager transactions = mock(PlatformTransactionManager.class);

	@Test void rejectsOneConnectionBeforeTouchingArtifactStorage(@TempDir Path temp) {
		try (var pool = new HikariDataSource()) {
			pool.setMaximumPoolSize(1);
			var directory = temp.resolve("artifacts");
			var error = assertThrows(IllegalStateException.class,
					() -> new JobArtifactStore(jdbc, transactions, pool, directory.toString(), 8, 12, 60));
			assertTrue(error.getMessage().contains("spring.datasource.hikari.maximum-pool-size"));
			assertFalse(Files.exists(directory));
		}
	}

	@Test void allowsOneConnectionWhenArtifactsAreDisabled() throws Exception {
		try (var pool = new HikariDataSource()) {
			pool.setMaximumPoolSize(1);
			assertFalse(new JobArtifactStore(jdbc, transactions, pool, "", 8, 12, 60).enabled());
		}
	}

	@Test
	@DisabledOnOs(OS.WINDOWS)
	void acceptsTwoConnectionsAndHikariDefault(@TempDir Path temp) throws Exception {
		try (var pool = new HikariDataSource()) {
			assertTrue(new JobArtifactStore(jdbc, transactions, pool, temp.resolve("default").toString(), 8, 12, 60).enabled());
			pool.setMaximumPoolSize(2);
			assertTrue(new JobArtifactStore(jdbc, transactions, pool, temp.resolve("two").toString(), 8, 12, 60).enabled());
		}
	}
}
