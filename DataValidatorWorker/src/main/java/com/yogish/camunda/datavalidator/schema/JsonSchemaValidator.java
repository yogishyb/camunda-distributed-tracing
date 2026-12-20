package com.yogish.camunda.datavalidator.schema;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.networknt.schema.Error;
import com.networknt.schema.Schema;
import com.networknt.schema.SchemaLocation;
import com.networknt.schema.SchemaRegistry;
import com.networknt.schema.SchemaRegistryConfig;
import com.networknt.schema.SpecificationVersion;
import com.yogish.camunda.common.exception.NonRetryableJobException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.springframework.stereotype.Component;

@Component
public class JsonSchemaValidator implements SchemaValidator {
    private static final String DRAFT = "https://json-schema.org/draft/2020-12/schema";

    // Only built-in Draft 2020-12 metaschema resources may be loaded.
    // Disable schema caching so a
    // newly registered schema cannot accidentally reuse a cached schema with the same $id.
    private final SchemaRegistry registry = SchemaRegistry.withDefaultDialect(
            SpecificationVersion.DRAFT_2020_12, builder -> builder
                    .schemaCacheEnabled(false)
                    .schemaLoader(loader -> loader.allow(iri ->
                            iri.toString().startsWith("https://json-schema.org/draft/2020-12/")))
                    .schemaRegistryConfig(SchemaRegistryConfig.builder()
                            .formatAssertionsEnabled(true).failFast(true).build()));
    private final Schema metaSchema = registry.getSchema(SchemaLocation.of(DRAFT));

    @Override
    public void validate(String payload, String schema) {
        if (payload == null || schema == null) {
            throw new NonRetryableJobException("Missing JSON payload or schema");
        }
        if (payload.getBytes(StandardCharsets.UTF_8).length > 262_144) {
            throw new NonRetryableJobException("Payload exceeds 256 KiB");
        }
        JsonNode instance = parse(payload, "Invalid JSON payload");
        if (schema.length() > 65_536) {
            throw new NonRetryableJobException("Registered schema exceeds 64 Ki characters");
        }
        JsonNode schemaNode = parse(schema, "Registered schema is invalid JSON");
        if (!schemaNode.isObject()) {
            throw new NonRetryableJobException("Expected a JSON schema object of at most 64 Ki characters");
        }
        checkReferences(schemaNode);

        try {
            if (!metaSchema.validate(schemaNode).isEmpty()) {
                throw new NonRetryableJobException("Registered schema is not valid Draft 2020-12");
            }
            Schema compiled = registry.getSchema(schemaNode);
            compiled.initializeValidators();
            List<Error> errors = compiled.validate(instance);
            if (!errors.isEmpty()) {
                // Keyword only, never payload content or values from validation messages.
                throw new NonRetryableJobException("JSON schema validation failed (keyword: "
                        + errors.getFirst().getKeyword() + ")");
            }
        } catch (NonRetryableJobException failure) {
            throw failure;
        } catch (RuntimeException invalidSchema) {
            throw new NonRetryableJobException("Registered schema could not be evaluated");
        }
    }

    private static JsonNode parse(String json, String error) {
        try {
            JsonNode value = StrictJson.MAPPER.readTree(json);
            if (value == null || value.isMissingNode()) {
                throw new NonRetryableJobException(error);
            }
            return value;
        } catch (JsonProcessingException invalidJson) {
            throw new NonRetryableJobException(error);
        }
    }

    // Only the standard dialect and document-local references are supported.
    // This also prevents reading arbitrary classpath or file resources.
    private static void checkReferences(JsonNode node) {
        if (node.isObject()) {
            JsonNode dialect = node.get("$schema");
            if (dialect != null && !DRAFT.equals(dialect.asText())) {
                throw new NonRetryableJobException("Only JSON Schema Draft 2020-12 is supported");
            }
            for (String keyword : new String[]{"$ref", "$dynamicRef", "$recursiveRef"}) {
                JsonNode reference = node.get(keyword);
                if (reference != null && (!reference.isTextual() || !reference.asText().startsWith("#"))) {
                    throw new NonRetryableJobException("External schema references are not supported");
                }
            }
            // Visit only positions that contain subschemas. Property names and
            // literal enum/const/example values can legitimately include "$ref".
            for (String keyword : new String[]{"$defs", "properties", "patternProperties", "dependentSchemas",
                    "allOf", "anyOf", "oneOf", "prefixItems"}) {
                JsonNode children = node.path(keyword);
                if (children.isContainerNode()) {
                    children.forEach(JsonSchemaValidator::checkReferences);
                }
            }
            for (String keyword : new String[]{"items", "contains", "additionalProperties",
                    "unevaluatedProperties", "unevaluatedItems", "propertyNames", "not", "if", "then", "else",
                    "contentSchema"}) {
                checkReferences(node.path(keyword));
            }
        }
    }
}
