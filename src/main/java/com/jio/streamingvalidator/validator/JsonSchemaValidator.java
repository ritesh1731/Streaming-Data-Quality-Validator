package com.jio.streamingvalidator.validator;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.networknt.schema.JsonSchema;
import com.networknt.schema.JsonSchemaFactory;
import com.networknt.schema.SpecVersion;
import com.networknt.schema.ValidationMessage;
import lombok.extern.slf4j.Slf4j;
import org.springframework.core.io.ClassPathResource;
import org.springframework.stereotype.Component;

import jakarta.annotation.PostConstruct;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * Validates JSON messages against JSON Schema definitions.
 * Schemas are loaded once from src/main/resources/schemas/ at startup.
 */
@Slf4j
@Component
public class JsonSchemaValidator {

    private final ObjectMapper objectMapper = new ObjectMapper();
    private JsonSchema streamEventSchema;

    /**
     * Load schemas once when the app starts (not on every message — that would be slow).
     */
    @PostConstruct
    public void loadSchemas() {
        try {
            JsonSchemaFactory factory = JsonSchemaFactory.getInstance(SpecVersion.VersionFlag.V7);
            InputStream schemaStream = new ClassPathResource("schemas/stream-event-schema.json")
                    .getInputStream();
            this.streamEventSchema = factory.getSchema(schemaStream);
            log.info("[JIO-VALIDATOR] JSON schemas loaded successfully from classpath");
        } catch (Exception e) {
            log.error("[JIO-VALIDATOR] FATAL: Failed to load JSON schemas: {}", e.getMessage());
            throw new RuntimeException("Cannot load validation schemas — check schemas/ folder", e);
        }
    }

    /**
     * Validates a raw JSON string against the stream event schema.
     *
     * @param rawJson  the incoming Kafka message value
     * @return list of violation messages (empty list = valid)
     */
    public List<String> validate(String rawJson) {
        List<String> violations = new ArrayList<>();

        if (rawJson == null || rawJson.isBlank()) {
            violations.add("Message is null or empty");
            return violations;
        }

        try {
            JsonNode jsonNode = objectMapper.readTree(rawJson);
            Set<ValidationMessage> errors = streamEventSchema.validate(jsonNode);

            for (ValidationMessage error : errors) {
                violations.add(error.getMessage());
            }

        } catch (Exception e) {
            violations.add("JSON parse error: " + e.getMessage());
        }

        return violations;
    }

    /**
     * Quick check — is this string valid JSON at all?
     */
    public boolean isValidJson(String rawJson) {
        if (rawJson == null || rawJson.isBlank()) return false;
        try {
            objectMapper.readTree(rawJson);
            return true;
        } catch (Exception e) {
            return false;
        }
    }
}
