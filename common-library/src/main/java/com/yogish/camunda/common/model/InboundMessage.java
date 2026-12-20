package com.yogish.camunda.common.model;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.JsonNode;
import java.time.Instant;
import java.util.Map;

public record InboundMessage(String messageId,
                             @JsonInclude(JsonInclude.Include.NON_NULL) String messageName,
                             String contentType,
                             String payload, Map<String, JsonNode> attributes,
                             @JsonFormat(shape = JsonFormat.Shape.STRING) Instant receivedAt) {
    public InboundMessage {
        attributes = attributes == null ? Map.of() : Map.copyOf(attributes);
    }
}
