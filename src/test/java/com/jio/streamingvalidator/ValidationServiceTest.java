package com.jio.streamingvalidator;

import com.jio.streamingvalidator.model.ValidationResult;
import com.jio.streamingvalidator.producer.DeadLetterProducer;
import com.jio.streamingvalidator.service.MetricsService;
import com.jio.streamingvalidator.service.ValidationService;
import com.jio.streamingvalidator.validator.JsonSchemaValidator;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/**
 * Unit tests for the Jio Streaming Data Quality Validator.
 *
 * Tests cover:
 *  - Valid events should pass
 *  - Missing required fields should fail
 *  - Invalid enum values should fail
 *  - Non-JSON input should be PARSE_ERROR
 *  - Null input should be PARSE_ERROR
 */
@DisplayName("Jio Streaming Validator — Unit Tests")
class ValidationServiceTest {

    private ValidationService validationService;
    private JsonSchemaValidator schemaValidator;

    // ─── Test Data ────────────────────────────────────────────────────────────────

    /** A perfectly valid Jio streaming event */
    private static final String VALID_EVENT = """
        {
          "eventId": "evt-uuid-001",
          "userId": "jio-user-12345",
          "eventType": "PLAY",
          "contentId": "content-RRR-2022",
          "contentTitle": "RRR - Rise Roar Revolt",
          "platform": "JIOCINEMA",
          "deviceType": "MOBILE",
          "timestamp": 1700000000000,
          "quality": "1080p",
          "bitrate": 5000,
          "playbackPosition": 0,
          "sessionId": "sess-abc-001",
          "region": "Maharashtra"
        }
        """;

    /** Missing required fields: eventId, userId, sessionId */
    private static final String MISSING_REQUIRED_FIELDS = """
        {
          "eventType": "PLAY",
          "contentId": "content-001",
          "platform": "JIOCINEMA",
          "timestamp": 1700000000000
        }
        """;

    /** Invalid enum values for eventType and platform */
    private static final String INVALID_ENUM_VALUES = """
        {
          "eventId": "evt-001",
          "userId": "user-001",
          "eventType": "WATCH",
          "contentId": "content-001",
          "platform": "NETFLIX",
          "timestamp": 1700000000000,
          "sessionId": "sess-001"
        }
        """;

    /** Extra fields not allowed by schema (additionalProperties: false) */
    private static final String EXTRA_FIELDS = """
        {
          "eventId": "evt-001",
          "userId": "user-001",
          "eventType": "PLAY",
          "contentId": "content-001",
          "platform": "JIOTV",
          "timestamp": 1700000000000,
          "sessionId": "sess-001",
          "unknownField": "this is not in schema"
        }
        """;

    private static final String NOT_JSON        = "this is not json { broken";
    private static final String EMPTY_STRING    = "";
    private static final String NULL_VALUE      = null;

    @BeforeEach
    void setUp() {
        // Real schema validator (loads actual schema files)
        schemaValidator = new JsonSchemaValidator();
        schemaValidator.loadSchemas();

        // Mock Kafka and metrics dependencies
        DeadLetterProducer  deadLetterProducer = mock(DeadLetterProducer.class);
        KafkaTemplate<String, String> kafkaTemplate = mock(KafkaTemplate.class);
        MetricsService metricsService = new MetricsService(new SimpleMeterRegistry());

        validationService = new ValidationService(
                schemaValidator, deadLetterProducer, kafkaTemplate, metricsService);
    }

    // ─── Tests ───────────────────────────────────────────────────────────────────

    @Test
    @DisplayName("Valid event should pass validation with no violations")
    void testValidEvent() {
        ValidationResult result = validationService.validate(VALID_EVENT, "test-topic", 0, 1L);

        assertEquals(ValidationResult.Status.VALID, result.getStatus());
        assertTrue(result.isValid());
        assertTrue(result.getViolations().isEmpty(), "Valid event should have no violations");
        assertNotNull(result.getEvent());
        assertEquals("evt-uuid-001", result.getEvent().getEventId());
    }

    @Test
    @DisplayName("Event missing required fields should be INVALID")
    void testMissingRequiredFields() {
        ValidationResult result = validationService.validate(MISSING_REQUIRED_FIELDS, "test-topic", 0, 2L);

        assertEquals(ValidationResult.Status.INVALID, result.getStatus());
        assertFalse(result.isValid());
        assertFalse(result.getViolations().isEmpty(), "Should report missing field violations");

        // Should flag missing eventId, userId, sessionId
        long missingFieldViolations = result.getViolations().stream()
                .filter(v -> v.contains("missing") || v.contains("required"))
                .count();
        assertTrue(missingFieldViolations > 0, "Should have at least one 'missing field' violation");
    }

    @Test
    @DisplayName("Event with invalid enum values should be INVALID")
    void testInvalidEnumValues() {
        ValidationResult result = validationService.validate(INVALID_ENUM_VALUES, "test-topic", 0, 3L);

        assertEquals(ValidationResult.Status.INVALID, result.getStatus());
        assertFalse(result.isValid());
        assertFalse(result.getViolations().isEmpty());
    }

    @Test
    @DisplayName("Event with extra unknown fields should be INVALID (additionalProperties: false)")
    void testExtraFields() {
        ValidationResult result = validationService.validate(EXTRA_FIELDS, "test-topic", 0, 4L);

        assertEquals(ValidationResult.Status.INVALID, result.getStatus());
        assertFalse(result.isValid());
    }

    @Test
    @DisplayName("Non-JSON string should produce PARSE_ERROR")
    void testNonJsonInput() {
        ValidationResult result = validationService.validate(NOT_JSON, "test-topic", 0, 5L);

        assertEquals(ValidationResult.Status.PARSE_ERROR, result.getStatus());
        assertFalse(result.isValid());
        assertFalse(result.getViolations().isEmpty());
    }

    @Test
    @DisplayName("Empty string should produce PARSE_ERROR")
    void testEmptyString() {
        ValidationResult result = validationService.validate(EMPTY_STRING, "test-topic", 0, 6L);

        assertEquals(ValidationResult.Status.PARSE_ERROR, result.getStatus());
        assertFalse(result.isValid());
    }

    @Test
    @DisplayName("Null message should produce PARSE_ERROR")
    void testNullMessage() {
        ValidationResult result = validationService.validate(NULL_VALUE, "test-topic", 0, 7L);

        assertEquals(ValidationResult.Status.PARSE_ERROR, result.getStatus());
        assertFalse(result.isValid());
    }

    @Test
    @DisplayName("Validation result should contain correct metadata")
    void testValidationMetadata() {
        ValidationResult result = validationService.validate(VALID_EVENT, "jio.stream.events", 2, 42L);

        assertEquals("jio.stream.events", result.getSourceTopic());
        assertEquals(2, result.getPartition());
        assertEquals(42L, result.getOffset());
        assertNotNull(result.getValidatedAt());
        assertTrue(result.getProcessingTimeMs() >= 0);
    }
}
