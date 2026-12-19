package com.yogish.camunda.common.model;

/** Shared by direct starts and BPMN message starts. The event initializes the persistent state. */
public record MessageStartVariables(InboundMessage ingestionMessage, WorkflowContext workflowContext) {}
