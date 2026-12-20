package com.yogish.camunda.starterservice.inbound;

import com.yogish.camunda.common.model.WorkflowContext;
import com.yogish.camunda.common.tracing.WorkflowTracing;
import io.camunda.client.CamundaClient;
import io.opentelemetry.api.trace.SpanKind;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.*;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.stereotype.Service;

@Slf4j
@Service
class KafkaWorkflowStarter {
    record Metadata(String cluster, String topic, int partition, long offset, String keyBase64) {}
    record Message(String messageId, String connectionProfileName, int messageVersion,
                   String sourceType, String payload, Map<String,String> headers,
                   Metadata sourceMetadata, Instant receivedAt) {}
    record Start(Map<String,Message> connectionProfileInboundMessage, WorkflowContext workflowContext) {}

    private final CamundaClient client;
    private final WorkflowTracing tracing;
    private final ProfileInstances history;

    KafkaWorkflowStarter(CamundaClient client, WorkflowTracing tracing, ProfileInstances history) {
        this.history = history;
        this.client = client;
        this.tracing = tracing;
    }

    private static String decode(byte[] bytes) {
        try {
            return StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes)).toString();
        } catch (CharacterCodingException e) {
            throw new IllegalArgumentException("Expected UTF-8 payload");
        }
    }

    void start(Profile profile, ConsumerRecord<byte[],byte[]> record) {
        if (record.value() == null) {
            log.warn("Skipping Kafka tombstone (null value) for profile {}, topic {}, partition {}, offset {}",
                    profile.id(), record.topic(), record.partition(), record.offset());
            return;
        }
        if (record.value().length > 262144)
            throw new IllegalArgumentException("Oversized Kafka payload");
        Map<String,String> headers = new LinkedHashMap<>();
        record.headers().forEach(h -> {
            if (h.value() != null) {
                try {
                    headers.put(h.key(), decode(h.value()));
                } catch (IllegalArgumentException binary) {
                    headers.put(h.key(), "base64:" + Base64.getEncoder().encodeToString(h.value()));
                }
            }
        });
        var metadata = new Metadata(profile.cluster(), record.topic(), record.partition(), record.offset(),
                record.key() == null ? null : Base64.getEncoder().encodeToString(record.key()));
        String id = profile.id() + ":" + record.topic() + ":" + record.partition() + ":" + record.offset();
        var message = new Message(id, profile.name(), profile.messageVersion(), "KAFKA",
                decode(record.value()), headers, metadata, Instant.now());
        dispatch(profile, message, "KAFKA");
    }

    String upload(Profile profile, byte[] bytes, String transport) {
        if (bytes.length > 262144) throw new IllegalArgumentException("Oversized payload");
        String payload = decode(bytes);
        if (payload.isBlank()) throw new IllegalArgumentException("Empty payload");
        var message = new Message(UUID.randomUUID().toString(), profile.name(), profile.messageVersion(),
                "MANUAL", payload, Map.of(), null, Instant.now());
        return dispatch(profile, message, transport);
    }

    private String dispatch(Profile profile, Message message, String transport) {
        var span = message.sourceType().equals("MANUAL")
                ? tracing.startSpan("profile.upload", SpanKind.INTERNAL, io.opentelemetry.context.Context.current())
                : tracing.startSpan("kafka.receive", SpanKind.CONSUMER, tracing.extract(message.headers()));
        try (var scope = span.makeCurrent()) {
            span.setAttribute("inbound.profile", profile.name());
            span.setAttribute("inbound.transport", transport);
            span.setAttribute("inbound.source", message.sourceType());
            return tracing.inSpan("camunda.workflow.start", SpanKind.CLIENT, () -> {
                var command = client.newCreateInstanceCommand().bpmnProcessId(profile.workflow());
                var selected = profile.workflowVersion() == null ? command.latestVersion()
                        : command.version(profile.workflowVersion());
                var input = new Start(Map.of(profile.message(), message), tracing.createWorkflowContext()
                        .withOrigin(new WorkflowContext.Origin(transport, profile.id(), profile.name())));
                var instance = selected.variables(input).send().join();
                log.info("instance created [{}] \n for payload :\n {}",instance.getProcessInstanceKey(),message.payload);
                String key = Long.toString(instance.getProcessInstanceKey());
                log.info("Instance Created with ID {} for flow : {}",instance.getProcessInstanceKey(),
                        instance.getBpmnProcessId());
                span.setAttribute("camunda.process.instance.key", key);
                history.record(input.workflowContext().inboundProfile(), instance.getProcessInstanceKey());
                return key;
            });
        } catch (RuntimeException error) {
            WorkflowTracing.recordFailure(span, error);
            throw error;
        } finally {
            span.end();
        }
    }
}
