package io.zeroyaml.controlplane.orchestration;

import java.time.Duration;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

@ConfigurationProperties("zeroyaml.pipeline")
record PipelineRunProperties(
		@DefaultValue("10m") Duration jobTimeout,
		@DefaultValue("1h") Duration runTimeout,
		@DefaultValue("5") int maxDispatchAttempts) {

	PipelineRunProperties {
		validateTimeout(jobTimeout, "job-timeout");
		validateTimeout(runTimeout, "run-timeout");
		if (maxDispatchAttempts < 1 || maxDispatchAttempts > 10) {
			throw new IllegalArgumentException("zeroyaml.pipeline.max-dispatch-attempts must be between 1 and 10");
		}
	}

	private static void validateTimeout(Duration value, String property) {
		if (value.compareTo(Duration.ofSeconds(1)) < 0 || value.compareTo(Duration.ofDays(1)) > 0) {
			throw new IllegalArgumentException("zeroyaml.pipeline." + property + " must be between 1s and 24h");
		}
	}
}
