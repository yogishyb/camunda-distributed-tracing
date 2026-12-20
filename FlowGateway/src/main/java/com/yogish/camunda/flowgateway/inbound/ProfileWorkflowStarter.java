package com.yogish.camunda.flowgateway.inbound;

import com.yogish.camunda.common.model.WorkflowContext;
import com.yogish.camunda.common.tracing.WorkflowTracing;
import com.yogish.camunda.flowgateway.workflow.WorkflowEngine;
import io.opentelemetry.api.trace.SpanKind;
import java.time.Instant;
import java.util.*;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

@Slf4j
@Service
class ProfileWorkflowStarter {
    record Metadata(String cluster, String topic, int partition, long offset, String keyBase64) {}
    record Message(String messageId, String connectionProfileName, int messageVersion,
                   String sourceType, String payload, Map<String,String> headers,
                   Metadata sourceMetadata, Instant receivedAt) {}
    record Start(Map<String,Message> connectionProfileInboundMessage, WorkflowContext workflowContext) {}

    private final WorkflowEngine starts;
    private final WorkflowTracing tracing;

    ProfileWorkflowStarter(WorkflowEngine starts, WorkflowTracing tracing) {
        this.starts = starts;
        this.tracing = tracing;
    }

    String upload(Profile profile, byte[] bytes, String transport) {
        if (bytes.length > InboundPayload.MAX_BYTES) throw new IllegalArgumentException("Oversized payload");
        String payload = InboundPayload.decode(bytes);
        if (payload.isBlank()) throw new IllegalArgumentException("Empty payload");
        var message = new Message(UUID.randomUUID().toString(), profile.name(), profile.messageVersion(),
                "MANUAL", payload, Map.of(), null, Instant.now());
        return dispatch(profile, message, transport);
    }

    String dispatch(Profile profile, Message message, String transport) {
        var span = message.sourceType().equals("MANUAL")
                ? tracing.startSpan("profile.upload", SpanKind.INTERNAL, io.opentelemetry.context.Context.current())
                : tracing.startSpan("kafka.receive", SpanKind.CONSUMER, tracing.extract(message.headers()));
        try (var scope = span.makeCurrent()) {
            span.setAttribute("inbound.profile", profile.name());
            span.setAttribute("inbound.transport", transport);
            span.setAttribute("inbound.source", message.sourceType());
            var origin = new WorkflowContext.Origin(transport, profile.id(), profile.name());
            var result = starts.start(profile.workflow(),
                    profile.workflowVersion() == null ? null : profile.workflowVersion().toString(),
                    origin, context -> new Start(Map.of(profile.message(), message), context));
            String key = Long.toString(result.instanceKey());
            span.setAttribute("camunda.process.instance.key", key);
            log.info("Instance {} created for flow {} (profile {})", key, result.workflowName(), profile.id());
            return key;
        } catch (RuntimeException error) {
            WorkflowTracing.recordFailure(span, error);
            throw error;
        } finally {
            span.end();
        }
    }
}
