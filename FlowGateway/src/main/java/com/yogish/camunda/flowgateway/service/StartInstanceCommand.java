package com.yogish.camunda.flowgateway.service;

import com.yogish.camunda.common.model.InboundMessage;
import com.yogish.camunda.common.model.WorkflowContext.Origin;

public record StartInstanceCommand(String workflowName, String workflowVersion, InboundMessage incomingMessage, Origin origin) {
    public StartInstanceCommand(String workflowName, String workflowVersion, InboundMessage incomingMessage) {
        this(workflowName, workflowVersion, incomingMessage, null);
    }
}
