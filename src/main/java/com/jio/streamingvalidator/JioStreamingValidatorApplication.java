package com.jio.streamingvalidator;

import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * ============================================================
 *  Reliance Jio Platforms Limited
 *  Streaming Data Quality Validator
 *  Version: 1.0.0
 * ============================================================
 *
 *  Validates real-time Kafka streaming events against JSON schemas,
 *  tracks bad data, and routes invalid events to a Dead Letter Queue.
 */
@Slf4j
@SpringBootApplication
@EnableScheduling
public class JioStreamingValidatorApplication {

    public static void main(String[] args) {
        SpringApplication.run(JioStreamingValidatorApplication.class, args);
        log.info("========================================================");
        log.info("  Jio Streaming Data Quality Validator — STARTED");
        log.info("  Reliance Jio Platforms Limited (c) 2024");
        log.info("========================================================");
    }
}
