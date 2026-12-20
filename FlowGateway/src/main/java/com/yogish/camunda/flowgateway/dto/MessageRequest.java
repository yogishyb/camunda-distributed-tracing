package com.yogish.camunda.flowgateway.dto;

import com.fasterxml.jackson.databind.JsonNode;
import com.yogish.camunda.common.model.InboundMessage;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import com.yogish.camunda.flowgateway.inbound.InboundEnvelope;
import com.yogish.camunda.flowgateway.inbound.BpmnInboundVariables;
import java.util.Map;

public record MessageRequest(@Size(max = 128) String messageId,
                             @NotBlank String payload,
                             @Size(max = 64) Map<@NotBlank String, @NotNull JsonNode> attributes) {
    public InboundEnvelope toEnvelope() {
        return InboundEnvelope.http(messageId, payload, attributes);
    }

    public InboundMessage toMessage(String messageName) {
        return BpmnInboundVariables.httpMessage(messageName, toEnvelope());
    }
}
