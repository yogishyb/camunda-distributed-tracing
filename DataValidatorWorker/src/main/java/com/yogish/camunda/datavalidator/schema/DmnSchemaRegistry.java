package com.yogish.camunda.datavalidator.schema;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.yogish.camunda.common.exception.NonRetryableJobException;
import io.camunda.client.CamundaClient;
import io.camunda.client.api.command.EvaluateDecisionCommandStep1.EvaluateDecisionCommandStep2;
import io.camunda.client.api.response.EvaluateDecisionResponse;
import java.util.Map;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class DmnSchemaRegistry {
    private final CamundaClient client;
    private final String decisionId;

    public DmnSchemaRegistry(CamundaClient client,
                             @Value("${worker.schema-decision-id}") String decisionId) {
        this.client = client;
        this.decisionId = decisionId;
    }

    public RegisteredSchema lookup(String clientCode, String schemaId, String tenantId) {
        EvaluateDecisionCommandStep2 command = client.newEvaluateDecisionCommand()
                .decisionId(decisionId)
                .variables(Map.of("clientCode", clientCode, "schemaId", schemaId));
        if (tenantId != null && !tenantId.isBlank()) {
            command = command.tenantId(tenantId);
        }
        // Transport exceptions propagate to the shared retry handler.
        EvaluateDecisionResponse response = command.send().join();
        if ((response.getFailedDecisionId() != null && !response.getFailedDecisionId().isBlank())
                || (response.getFailureMessage() != null && !response.getFailureMessage().isBlank())) {
            throw new NonRetryableJobException("Schema registry decision evaluation failed");
        }

        try {
            String output = response.getDecisionOutput();
            if (output == null || output.isBlank() || output.length() > 262_144) {
                throw new NonRetryableJobException("Invalid or empty schema registry result");
            }
            JsonNode result = StrictJson.MAPPER.readTree(output);
            if (result == null || result.isNull() || result.isArray() && result.isEmpty()) {
                throw new NonRetryableJobException("No registered schema for clientCode and schemaId");
            }
            if (!result.isObject()) {
                throw new NonRetryableJobException("Expected one schema registry result (UNIQUE hit policy)");
            }
            return new RegisteredSchema(requiredText(result, "schemaType", 32),
                    requiredText(result, "schema", 65_536));
        } catch (JsonProcessingException invalidOutput) {
            throw new NonRetryableJobException("Schema registry returned invalid JSON");
        }
    }

    private static String requiredText(JsonNode row, String field, int maxLength) {
        JsonNode value = row.path(field);
        if (!value.isTextual() || value.textValue().isBlank() || value.textValue().length() > maxLength) {
            throw new NonRetryableJobException("Invalid schema registry output: " + field);
        }
        return value.textValue();
    }
}
