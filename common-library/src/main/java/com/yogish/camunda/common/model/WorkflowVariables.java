package com.yogish.camunda.common.model;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.Map;

/** State projected by BPMN start-event output mappings. Subsequent job completions must only send their own result. */
public record WorkflowVariables(WorkflowContext workflowContext,
                                Map<String, InboundMessage> messageData,
                                Map<String, JsonNode> workerOutputData,
                                Map<String, JsonNode> decisions) {}
