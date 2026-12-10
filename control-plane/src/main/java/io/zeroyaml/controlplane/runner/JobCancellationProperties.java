package io.zeroyaml.controlplane.runner;

import java.nio.charset.StandardCharsets;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/** Validated cancellation credential shared by the Runner client and operator API. */
@Component
public final class JobCancellationProperties {
	private final String key;

	public JobCancellationProperties(@Value("${ZEROYAML_JOB_CANCELLATION_KEY:}") String key) {
		if (!key.isEmpty() && key.getBytes(StandardCharsets.UTF_8).length < 32) {
			throw new IllegalArgumentException("ZEROYAML_JOB_CANCELLATION_KEY must contain at least 32 bytes");
		}
		this.key = key;
	}

	/** Returns the credential for constructing authenticated Runner commands. */
	public String key() {
		return key;
	}
}
