package com.jio.streamingvalidator.service;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Tracks validation statistics for the Jio Streaming Validator.
 * Metrics are exposed at /actuator/prometheus for Grafana dashboards.
 */
@Slf4j
@Service
public class MetricsService {

    // ─── Prometheus Counters ──────────────────────────────────────────────────────

    private final Counter totalEventsCounter;
    private final Counter validEventsCounter;
    private final Counter invalidEventsCounter;
    private final Counter parseErrorsCounter;
    private final Counter dlqRoutedCounter;

    // ─── In-memory Stats (for REST API) ──────────────────────────────────────────

    private final AtomicLong totalProcessed  = new AtomicLong(0);
    private final AtomicLong totalValid      = new AtomicLong(0);
    private final AtomicLong totalInvalid    = new AtomicLong(0);
    private final AtomicLong totalParseErrors = new AtomicLong(0);

    public MetricsService(MeterRegistry registry) {
        this.totalEventsCounter = Counter.builder("jio_validator_events_total")
                .description("Total Kafka events received by Jio Validator")
                .register(registry);

        this.validEventsCounter = Counter.builder("jio_validator_events_valid_total")
                .description("Events that passed schema validation")
                .register(registry);

        this.invalidEventsCounter = Counter.builder("jio_validator_events_invalid_total")
                .description("Events that failed schema validation")
                .register(registry);

        this.parseErrorsCounter = Counter.builder("jio_validator_events_parse_errors_total")
                .description("Events that could not be parsed as JSON")
                .register(registry);

        this.dlqRoutedCounter = Counter.builder("jio_validator_dlq_routed_total")
                .description("Events routed to Dead Letter Queue")
                .register(registry);
    }

    public void recordEventReceived() {
        totalEventsCounter.increment();
        totalProcessed.incrementAndGet();
    }

    public void recordValidEvent() {
        validEventsCounter.increment();
        totalValid.incrementAndGet();
    }

    public void recordInvalidEvent() {
        invalidEventsCounter.increment();
        totalInvalid.incrementAndGet();
    }

    public void recordParseError() {
        parseErrorsCounter.increment();
        totalParseErrors.incrementAndGet();
    }

    public void recordDlqRouted() {
        dlqRoutedCounter.increment();
    }

    /** Logs a summary every 60 seconds to application logs */
    @Scheduled(fixedDelay = 60_000)
    public void logMetricsSummary() {
        long processed = totalProcessed.get();
        long valid     = totalValid.get();
        long invalid   = totalInvalid.get();
        long errors    = totalParseErrors.get();
        double validRate = processed > 0 ? (double) valid / processed * 100 : 0;

        log.info("══════════════════════════════════════════════════════");
        log.info("  JIO STREAMING VALIDATOR — 60s METRICS SUMMARY");
        log.info("  Total Processed : {}", processed);
        log.info("  Valid Events    : {}", valid);
        log.info("  Invalid Events  : {}", invalid);
        log.info("  Parse Errors    : {}", errors);
        log.info("  Valid Rate      : {:.2f}%", validRate);
        log.info("══════════════════════════════════════════════════════");
    }

    // ─── Getters for REST API ─────────────────────────────────────────────────────

    public long getTotalProcessed()   { return totalProcessed.get(); }
    public long getTotalValid()        { return totalValid.get(); }
    public long getTotalInvalid()      { return totalInvalid.get(); }
    public long getTotalParseErrors()  { return totalParseErrors.get(); }
}
