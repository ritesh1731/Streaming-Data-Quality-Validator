package com.jio.streamingvalidator.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;
import java.util.List;

/**
 * Holds the result of validating a single streaming event.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class ValidationResult {

    public enum Status {
        VALID,        // Event passed all schema checks
        INVALID,      // Event failed schema validation
        PARSE_ERROR   // Event could not be parsed as JSON
    }

    /** The original raw JSON message */
    private String rawMessage;

    /** Parsed event (null if parsing failed) */
    private StreamEvent event;

    /** VALID, INVALID, or PARSE_ERROR */
    private Status status;

    /** List of schema violation messages (empty if valid) */
    private List<String> violations;

    /** When this validation happened */
    private Instant validatedAt;

    /** Kafka topic the message came from */
    private String sourceTopic;

    /** Kafka partition number */
    private int partition;

    /** Kafka message offset */
    private long offset;

    /** How long validation took in milliseconds */
    private long processingTimeMs;

    /** Convenience method — is this event valid? */
    public boolean isValid() {
        return Status.VALID.equals(this.status);
    }
}
