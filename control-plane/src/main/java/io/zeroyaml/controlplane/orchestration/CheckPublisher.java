package io.zeroyaml.controlplane.orchestration;

import java.util.Map;
import java.util.UUID;

import io.zeroyaml.controlplane.domain.repository.RepositoryIdentity;

/**
 * Application-facing access to the checks a source provider shows on a commit.
 *
 * <p>Both write operations finish within one minute, because a publisher claims a
 * check for a limited time. They throw {@link CheckPublicationException} when the
 * provider does not confirm the write.</p>
 */
public interface CheckPublisher {

	/** Check publication is opt-in. */
	boolean enabled();

	/** Returns the absolute URL that serves {@code path} to readers of a check. */
	String detailsUrl(String path);

	/** Returns the remote check for {@code identity}, creating a queued one only when none exists. */
	long findOrCreate(RepositoryIdentity repository, String revision, UUID identity, String pendingSummary);

	/** Replaces the status, conclusion, details URL, and output of an existing check. */
	void update(RepositoryIdentity repository, long id, Map<String, ?> body);
}
