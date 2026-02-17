package com.jio.streamingvalidator.consumer;

import com.jio.streamingvalidator.config.KafkaConfig;
import com.jio.streamingvalidator.model.ValidationResult;
import com.jio.streamingvalidator.service.ValidationService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * Kafka Consumer — listens to the main stream events topic.
 * Triggers schema validation for every incoming message.
 *
 * Uses MANUAL acknowledgment: only commits offset after
 * successful processing (prevents data loss on failures).
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class StreamEventConsumer {

    private final ValidationService validationService;

    /**
     * Main listener for jio.stream.events topic.
     */
    @KafkaListener(
        topics      = KafkaConfig.TOPIC_STREAM_EVENTS,
        groupId     = "${jio.kafka.consumer.group-id}",
        concurrency = "3"
    )
    public void consumeStreamEvent(
            ConsumerRecord<String, String> record,
            Acknowledgment acknowledgment) {

        log.debug("[JIO-CONSUMER] Received: topic={} partition={} offset={}",
                record.topic(), record.partition(), record.offset());

        try {
            ValidationResult result = validationService.validate(
                    record.value(),
                    record.topic(),
                    record.partition(),
                    record.offset()
            );

            if (result.isValid()) {
                log.debug("[JIO-CONSUMER] Event validated successfully");
            } else {
                log.warn("[JIO-CONSUMER] Event routed to DLQ — status: {}, violations: {}",
                        result.getStatus(), result.getViolations());
            }

            // Commit Kafka offset — message has been processed
            acknowledgment.acknowledge();

        } catch (Exception e) {
            log.error("[JIO-CONSUMER] Critical error at partition={} offset={}: {}",
                    record.partition(), record.offset(), e.getMessage(), e);
            // Do NOT acknowledge — Kafka will redeliver this message
        }
    }
}
