package io.zeroyaml.controlplane.execution;

/**
 * Reports a plan whose source or execution fields are unsupported by the Runner.
 * Messages identify the field without exposing its value.
 */
public final class InvalidExecutionPlanException extends IllegalArgumentException {

	InvalidExecutionPlanException(String message) {
		super(message);
	}
}
