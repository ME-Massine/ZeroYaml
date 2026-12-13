package io.zeroyaml.controlplane.orchestration;

import java.time.Duration;
import java.util.Objects;

/** A sanitized provider or credential failure with the delay before the next attempt. */
public class CheckPublicationException extends RuntimeException {

	private final Duration retryAfter;
	private final boolean rateLimited;

	public CheckPublicationException(String message) {
		this(message, Duration.ofMinutes(1), false);
	}

	public CheckPublicationException(String message, Duration retryAfter, boolean rateLimited) {
		super(message);
		this.retryAfter = Objects.requireNonNull(retryAfter, "retryAfter must not be null");
		this.rateLimited = rateLimited;
	}

	public Duration retryAfter() {
		return retryAfter;
	}

	/** Whether the provider refuses every check of this publisher until the delay has passed. */
	public boolean rateLimited() {
		return rateLimited;
	}
}
