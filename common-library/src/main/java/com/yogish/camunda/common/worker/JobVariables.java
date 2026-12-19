package com.yogish.camunda.common.worker;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.databind.JsonNode;
import com.yogish.camunda.common.model.WorkflowContext;

@JsonIgnoreProperties(ignoreUnknown = true)
public record JobVariables(WorkflowContext workflowContext, JsonNode workerConfig) {}
