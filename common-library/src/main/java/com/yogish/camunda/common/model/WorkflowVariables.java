package com.yogish.camunda.common.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;
import java.util.Map;

/** State projected by BPMN start-event output mappings. Subsequent job completions must only send their own workerOutputData. */
public record WorkflowVariables(WorkflowContext workflowContext,
                                @JsonProperty("MESSAGES_DATA") Map<String, InboundMessage> messages,
                                Map<String, JsonNode> workerOutputData,
                                Map<String, JsonNode> decisions) {}
