package io.zeroyaml.controlplane.execution;

import com.zaxxer.hikari.HikariDataSource;
import jakarta.annotation.PreDestroy;
import org.springframework.boot.jdbc.autoconfigure.JdbcConnectionDetails;
import org.springframework.stereotype.Component;

/** Keeps connections held during artifact filesystem I/O out of the lifecycle pool. */
@Component
final class ArtifactDatabase implements AutoCloseable {
	private final HikariDataSource source = new HikariDataSource();

	ArtifactDatabase(JdbcConnectionDetails connection) {
		source.setPoolName("ZeroYAML-artifacts");
		source.setJdbcUrl(connection.getJdbcUrl());
		source.setUsername(connection.getUsername());
		source.setPassword(connection.getPassword());
		// Four upload handlers, one download open and one reaper per replica.
		// Start lazily and keep no idle minimum when capture is disabled.
		source.setMaximumPoolSize(6);
		source.setMinimumIdle(0);
		source.setConnectionTimeout(5000);
	}

	HikariDataSource source() { return source; }

	@Override
	@PreDestroy
	public void close() { source.close(); }
}
