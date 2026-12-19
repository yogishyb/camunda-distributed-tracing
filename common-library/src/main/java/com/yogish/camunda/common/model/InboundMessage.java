package com.yogish.camunda.common.model;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.databind.JsonNode;
import java.time.Instant;
import java.util.Map;

public record InboundMessage(String messageId, String messageName, String contentType,
                             String payload, Map<String, JsonNode> attributes,
                             @JsonFormat(shape = JsonFormat.Shape.STRING) Instant receivedAt) {
    public InboundMessage {
        attributes = attributes == null ? Map.of() : Map.copyOf(attributes);
    }
}
