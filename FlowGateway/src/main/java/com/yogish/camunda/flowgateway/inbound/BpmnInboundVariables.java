package com.yogish.camunda.flowgateway.inbound;

import com.yogish.camunda.common.model.InboundMessage;
import com.yogish.camunda.common.model.MessageStartVariables;
import com.yogish.camunda.common.model.WorkflowContext;
import java.time.Instant;
import com.fasterxml.jackson.annotation.JsonInclude;
import java.util.Map;

/** Compatibility projection: preserve the two currently deployed message shapes. */
public final class BpmnInboundVariables {
    private BpmnInboundVariables() {}

    public record ProfileMessage(String messageId, String connectionProfileName, int messageVersion,
                                String sourceType, String payload, Map<String,String> headers,
                                InboundEnvelope.KafkaMetadata sourceMetadata, Instant receivedAt) {}

    public record ProfileStart(Map<String, ProfileMessage> connectionProfileInboundMessage,
                               WorkflowContext workflowContext,
                               @JsonInclude(JsonInclude.Include.NON_NULL) String flowIngestionId) {
        public ProfileStart(Map<String, ProfileMessage> messages, WorkflowContext context) {
            this(messages, context, null);
        }
    }

    public static InboundMessage httpMessage(String messageName, InboundEnvelope envelope) {
        if (envelope.source() != InboundEnvelope.Source.HTTP)
            throw new IllegalArgumentException("Expected HTTP message");
        return new InboundMessage(envelope.messageId(), messageName, envelope.contentType(),
                envelope.payload(), envelope.attributes(), envelope.receivedAt());
    }

    /** Keep the existing HTTP BPMN shape while adding a root reconciliation identifier. */
    public record HttpStart(Map<String, ?> connectionProfileInboundMessage, WorkflowContext workflowContext,
                            String flowIngestionId) {}

    static Object directStart(RuntimeProfile profile, InboundEnvelope envelope, WorkflowContext context, String ingestionId) {
        if (envelope.source() == InboundEnvelope.Source.HTTP) {
            var variables=new MessageStartVariables(httpMessage(profile.message().name(), envelope), context);
            return ingestionId==null?variables:new HttpStart(variables.connectionProfileInboundMessage(),context,ingestionId);
        }
        var message = new ProfileMessage(envelope.messageId(), profile.name(), profile.message().version(),
                envelope.source().name(), envelope.payload(), envelope.headers(), envelope.sourceMetadata(), envelope.receivedAt());
        return new ProfileStart(Map.of(profile.message().name(), message), context, ingestionId);
    }
}
