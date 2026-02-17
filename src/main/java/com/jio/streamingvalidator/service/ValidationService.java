package com.jio.streamingvalidator.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.jio.streamingvalidator.config.KafkaConfig;
import com.jio.streamingvalidator.model.StreamEvent;
import com.jio.streamingvalidator.model.ValidationResult;
import com.jio.streamingvalidator.producer.DeadLetterProducer;
import com.jio.streamingvalidator.validator.JsonSchemaValidator;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.List;

/**
 * Core validation logic for the Jio Streaming Validator.
 *
 * Processing Flow:
 *   1. Receive raw JSON from Kafka consumer
 *   2. Check if it is valid JSON (parse check)
 *   3. Validate against JSON Schema rules
 *   4. VALID  → forward to jio.stream.events.valid topic
 *      INVALID → forward to DLQ (jio.stream.events.dlq) topic
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class ValidationService {

    private final JsonSchemaValidator schemaValidator;
    private final DeadLetterProducer  deadLetterProducer;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final MetricsService metricsService;
    private final ObjectMapper objectMapper = new ObjectMapper();

    /**
     * Main validation method — called for every incoming Kafka message.
     *
     * @param rawMessage  raw JSON string from Kafka
     * @param topic       source Kafka topic name
     * @param partition   Kafka partition number
     * @param offset      Kafka message offset
     * @return ValidationResult with status, violations, and metadata
     */
    public ValidationResult validate(String rawMessage, String topic, int partition, long offset) {

        long startTime = System.currentTimeMillis();
        metricsService.recordEventReceived();

        log.debug("[JIO-VALIDATOR] Processing message from {}[{}]@{}", topic, partition, offset);

        // ── Step 1: Is this valid JSON at all? ───────────────────────────────────

        if (!schemaValidator.isValidJson(rawMessage)) {
            metricsService.recordParseError();
            metricsService.recordDlqRouted();

            ValidationResult result = ValidationResult.builder()
                    .rawMessage(rawMessage)
                    .status(ValidationResult.Status.PARSE_ERROR)
                    .violations(List.of("Message is not valid JSON"))
                    .validatedAt(Instant.now())
                    .sourceTopic(topic)
                    .partition(partition)
                    .offset(offset)
                    .processingTimeMs(System.currentTimeMillis() - startTime)
                    .build();

            log.warn("[JIO-VALIDATOR] PARSE_ERROR at {}[{}]@{} — not valid JSON", topic, partition, offset);
            deadLetterProducer.sendToDlq(result);
            return result;
        }

        // ── Step 2: Schema Validation ─────────────────────────────────────────────

        List<String> violations = schemaValidator.validate(rawMessage);

        if (!violations.isEmpty()) {
            metricsService.recordInvalidEvent();
            metricsService.recordDlqRouted();

            ValidationResult result = ValidationResult.builder()
                    .rawMessage(rawMessage)
                    .status(ValidationResult.Status.INVALID)
                    .violations(violations)
                    .validatedAt(Instant.now())
                    .sourceTopic(topic)
                    .partition(partition)
                    .offset(offset)
                    .processingTimeMs(System.currentTimeMillis() - startTime)
                    .build();

            log.warn("[JIO-VALIDATOR] INVALID event at {}[{}]@{} — {} violation(s): {}",
                    topic, partition, offset, violations.size(), violations);

            deadLetterProducer.sendToDlq(result);
            return result;
        }

        // ── Step 3: Valid — parse and forward to valid-events topic ───────────────

        try {
            StreamEvent event = objectMapper.readValue(rawMessage, StreamEvent.class);
            metricsService.recordValidEvent();

            ValidationResult result = ValidationResult.builder()
                    .rawMessage(rawMessage)
                    .event(event)
                    .status(ValidationResult.Status.VALID)
                    .violations(List.of())
                    .validatedAt(Instant.now())
                    .sourceTopic(topic)
                    .partition(partition)
                    .offset(offset)
                    .processingTimeMs(System.currentTimeMillis() - startTime)
                    .build();

            kafkaTemplate.send(KafkaConfig.TOPIC_VALID_EVENTS, event.getEventId(), rawMessage);

            log.info("[JIO-VALIDATOR] VALID event: id={} user={} type={} platform={} time={}ms",
                    event.getEventId(), event.getUserId(),
                    event.getEventType(), event.getPlatform(),
                    System.currentTimeMillis() - startTime);

            return result;

        } catch (Exception e) {
            log.error("[JIO-VALIDATOR] Unexpected error processing event: {}", e.getMessage(), e);
            metricsService.recordParseError();

            return ValidationResult.builder()
                    .rawMessage(rawMessage)
                    .status(ValidationResult.Status.PARSE_ERROR)
                    .violations(List.of("Processing error: " + e.getMessage()))
                    .validatedAt(Instant.now())
                    .sourceTopic(topic)
                    .partition(partition)
                    .offset(offset)
                    .processingTimeMs(System.currentTimeMillis() - startTime)
                    .build();
        }
    }
}
