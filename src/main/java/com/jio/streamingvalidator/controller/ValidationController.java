package com.jio.streamingvalidator.controller;

import com.jio.streamingvalidator.model.ValidationResult;
import com.jio.streamingvalidator.service.MetricsService;
import com.jio.streamingvalidator.service.ValidationService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

/**
 * REST API for the Jio Streaming Data Quality Validator.
 *
 * Available Endpoints:
 *
 *   GET  /api/v1/health     — Health check (is the app running?)
 *   GET  /api/v1/metrics    — Validation statistics dashboard
 *   POST /api/v1/validate   — Manually validate a JSON event
 */
@Slf4j
@RestController
@RequestMapping("/api/v1")
@RequiredArgsConstructor
public class ValidationController {

    private final ValidationService validationService;
    private final MetricsService    metricsService;

    // ─── Health Check ─────────────────────────────────────────────────────────────

    /**
     * GET /api/v1/health
     * Returns the application health status.
     */
    @GetMapping("/health")
    public ResponseEntity<Map<String, Object>> health() {
        Map<String, Object> response = new HashMap<>();
        response.put("status",    "UP");
        response.put("service",   "Jio Streaming Data Quality Validator");
        response.put("company",   "Reliance Jio Platforms Limited");
        response.put("version",   "1.0.0");
        response.put("timestamp", Instant.now().toString());
        return ResponseEntity.ok(response);
    }

    // ─── Metrics Dashboard ────────────────────────────────────────────────────────

    /**
     * GET /api/v1/metrics
     * Returns real-time validation statistics.
     */
    @GetMapping("/metrics")
    public ResponseEntity<Map<String, Object>> getMetrics() {
        long processed = metricsService.getTotalProcessed();
        long valid     = metricsService.getTotalValid();
        long invalid   = metricsService.getTotalInvalid();
        long errors    = metricsService.getTotalParseErrors();
        double validRate = processed > 0 ? (double) valid / processed * 100 : 0;

        Map<String, Object> metrics = new HashMap<>();
        metrics.put("totalProcessed",   processed);
        metrics.put("validEvents",      valid);
        metrics.put("invalidEvents",    invalid);
        metrics.put("parseErrors",      errors);
        metrics.put("validRatePercent", String.format("%.2f", validRate));
        metrics.put("timestamp",        Instant.now().toString());

        return ResponseEntity.ok(metrics);
    }

    // ─── Manual Validation Endpoint ───────────────────────────────────────────────

    /**
     * POST /api/v1/validate
     *
     * Manually validate a JSON event via HTTP.
     * Useful for testing without sending to Kafka.
     *
     * Request body: raw JSON string of the event
     * Response: validation result with status and any violations
     */
    @PostMapping("/validate")
    public ResponseEntity<Map<String, Object>> validateEvent(@RequestBody String rawEvent) {
        log.info("[JIO-API] Manual validation request received");

        ValidationResult result = validationService.validate(
                rawEvent, "manual-api", 0, 0L);

        Map<String, Object> response = new HashMap<>();
        response.put("status",           result.getStatus().name());
        response.put("isValid",          result.isValid());
        response.put("violations",       result.getViolations());
        response.put("violationCount",   result.getViolations().size());
        response.put("processingTimeMs", result.getProcessingTimeMs());
        response.put("validatedAt",      result.getValidatedAt().toString());

        if (result.isValid()) {
            return ResponseEntity.ok(response);
        } else {
            return ResponseEntity.badRequest().body(response);
        }
    }
}
