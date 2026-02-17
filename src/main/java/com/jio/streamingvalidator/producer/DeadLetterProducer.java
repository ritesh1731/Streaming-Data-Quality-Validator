package com.jio.streamingvalidator.producer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.jio.streamingvalidator.config.KafkaConfig;
import com.jio.streamingvalidator.model.ValidationResult;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.Map;

/**
 * Sends invalid or unparseable events to the Dead Letter Queue (DLQ).
 *
 * Each DLQ message contains:
 *   - The original raw message (so you can see what was wrong)
 *   - Full list of schema violations
 *   - Metadata: source topic, partition, offset, timestamp
 *
 * Operations teams can monitor the DLQ topic to detect data quality issues.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class DeadLetterProducer {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper = new ObjectMapper();

    /**
     * Sends a failed ValidationResult to the DLQ Kafka topic.
     *
     * @param result the ValidationResult containing the bad event + violations
     */
    public void sendToDlq(ValidationResult result) {
        try {
            // Build a rich DLQ message with full context
            Map<String, Object> dlqPayload = new HashMap<>();
            dlqPayload.put("originalMessage",  result.getRawMessage());
            dlqPayload.put("violations",        result.getViolations());
            dlqPayload.put("status",            result.getStatus().name());
            dlqPayload.put("sourceTopic",       result.getSourceTopic());
            dlqPayload.put("partition",         result.getPartition());
            dlqPayload.put("offset",            result.getOffset());
            dlqPayload.put("validatedAt",       result.getValidatedAt() != null
                                                    ? result.getValidatedAt().toString() : null);
            dlqPayload.put("processingTimeMs",  result.getProcessingTimeMs());
            dlqPayload.put("dlqVersion",        "1.0");

            String dlqJson = objectMapper.writeValueAsString(dlqPayload);
            String dlqKey  = "dlq-" + System.currentTimeMillis();

            kafkaTemplate.send(KafkaConfig.TOPIC_DLQ, dlqKey, dlqJson);

            log.info("[JIO-DLQ] Bad event sent to DLQ — status={} violations={}",
                    result.getStatus(), result.getViolations());

        } catch (Exception e) {
            log.error("[JIO-DLQ] Failed to send event to DLQ: {}", e.getMessage(), e);
        }
    }
}
