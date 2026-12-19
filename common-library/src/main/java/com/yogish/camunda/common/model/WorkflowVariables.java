package com.yogish.camunda.common.model;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.Map;

/** Complete initial state. Subsequent job completions must only send their own result. */
public record WorkflowVariables(WorkflowContext workflowContext,
                                Map<String, InboundMessage> messageData,
                                Map<String, JsonNode> workerOutputData,
                                Map<String, JsonNode> decisions) {
    public static WorkflowVariables start(WorkflowContext context, InboundMessage message) {
        return new WorkflowVariables(context, Map.of(message.messageName(), message), Map.of(), Map.of());
    }
}
