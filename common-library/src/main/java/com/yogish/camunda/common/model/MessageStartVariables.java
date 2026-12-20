package com.yogish.camunda.common.model;

import java.util.Map;

/** HTTP starts use the same named message map as Kafka starts. */
public record MessageStartVariables(Map<String, InboundMessage> connectionProfileInboundMessage,
                                    WorkflowContext workflowContext) {
    // Profile definition names cannot contain @. A manual test has no profile.
    public static final String MANUAL_KEY = "@manual";

    public MessageStartVariables(InboundMessage message, WorkflowContext context) {
        this(Map.of(message.messageName() == null ? MANUAL_KEY : message.messageName(), message), context);
    }
}
