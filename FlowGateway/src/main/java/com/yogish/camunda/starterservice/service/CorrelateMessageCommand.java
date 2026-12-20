package com.yogish.camunda.starterservice.service;

import com.yogish.camunda.common.model.InboundMessage;
import com.yogish.camunda.common.model.WorkflowContext.Origin;
import java.time.Duration;

public record CorrelateMessageCommand(String correlationKey, Duration timeToLive, InboundMessage incomingMessage, Origin origin) {
    public CorrelateMessageCommand(String correlationKey, Duration timeToLive, InboundMessage incomingMessage) {
        this(correlationKey, timeToLive, incomingMessage, null);
    }
}
