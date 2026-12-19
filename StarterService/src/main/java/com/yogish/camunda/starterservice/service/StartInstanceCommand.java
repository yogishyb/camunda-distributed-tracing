package com.yogish.camunda.starterservice.service;

import com.yogish.camunda.common.model.InboundMessage;

public record StartInstanceCommand(String workflowName, String workflowVersion, InboundMessage incomingMessage) {}
