package com.jio.streamingvalidator.exception;

import java.util.List;

/**
 * Thrown when a streaming event fails JSON schema validation.
 * Carries the full list of violation messages for logging/debugging.
 */
public class SchemaValidationException extends RuntimeException {

    private final List<String> violations;

    public SchemaValidationException(String message, List<String> violations) {
        super(message);
        this.violations = violations;
    }

    public SchemaValidationException(String message, List<String> violations, Throwable cause) {
        super(message, cause);
        this.violations = violations;
    }

    /**
     * Returns the list of schema violation messages.
     * Example: ["$.eventId: is missing but it is required", "$.platform: does not have a value in the enumeration"]
     */
    public List<String> getViolations() {
        return violations;
    }

    @Override
    public String toString() {
        return "SchemaValidationException{" +
                "message='" + getMessage() + "'" +
                ", violations=" + violations +
                '}';
    }
}
