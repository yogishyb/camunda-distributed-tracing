package com.yogish.camunda.starterservice.dto;

import com.fasterxml.jackson.databind.JsonNode;
import com.yogish.camunda.common.model.InboundMessage;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;

public record MessageRequest(@Size(max = 128) String messageId,
                             @NotBlank @Size(max = 128) String messageName,
                             @NotBlank String payload,
                             @Size(max = 64) Map<@NotBlank String, @NotNull JsonNode> attributes) {
    public InboundMessage toMessage() {
        String id = messageId == null || messageId.isBlank() ? UUID.randomUUID().toString() : messageId.strip();
        return new InboundMessage(id, messageName.strip(), "application/json", payload, attributes, Instant.now());
    }
}
