package com.yogish.camunda.common.model;

/** Sent only for a BPMN message start. The event initializes the persistent state. */
public record MessageStartVariables(InboundMessage incomingMessage, WorkflowContext workflowContext) {}
