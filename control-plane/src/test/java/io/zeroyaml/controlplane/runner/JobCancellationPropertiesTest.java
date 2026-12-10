package io.zeroyaml.controlplane.runner;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertEquals;
import org.junit.jupiter.api.Test;

class JobCancellationPropertiesTest {
	@Test
	void validatesTheCredentialAtTheConfigurationBoundary() {
		assertThrows(IllegalArgumentException.class, () -> new JobCancellationProperties("short"));
		assertEquals("", new JobCancellationProperties("").key());
		assertEquals("x".repeat(32), new JobCancellationProperties("x".repeat(32)).key());
	}
}
