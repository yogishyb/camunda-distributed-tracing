package com.yogish.camunda.common.model;

import java.util.Map;

/** A correlated message carries no new workflow context. */
public record MessageVariables(Map<String, InboundMessage> connectionProfileInboundMessage) {
    public MessageVariables(InboundMessage message) {
        this(Map.of(message.messageName(), message));
    }
}
