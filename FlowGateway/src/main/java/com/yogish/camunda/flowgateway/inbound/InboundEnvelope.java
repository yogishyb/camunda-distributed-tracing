package com.yogish.camunda.flowgateway.inbound;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/** Transport-independent message received by the runtime. Not a BPMN wire DTO. */
public record InboundEnvelope(String messageId, Source source, String contentType, String payload,
                              Map<String, JsonNode> attributes, Map<String, String> headers,
                              KafkaMetadata sourceMetadata, Instant receivedAt) {
    public static final int MAX_PAYLOAD_BYTES = 262_144;

    public enum Source { HTTP, KAFKA, MANUAL }

    public record KafkaMetadata(String cluster, String topic, int partition, long offset, String keyBase64) {}

    public InboundEnvelope {
        if (messageId == null || messageId.isBlank()) throw new IllegalArgumentException("Missing message ID");
        Objects.requireNonNull(source);
        Objects.requireNonNull(contentType);
        Objects.requireNonNull(payload);
        Objects.requireNonNull(receivedAt);
        attributes = attributes == null ? Map.of() : Map.copyOf(attributes);
        headers = headers == null ? Map.of() : Map.copyOf(headers);
        if ((source == Source.KAFKA) != (sourceMetadata != null))
            throw new IllegalArgumentException("Kafka metadata must represent a Kafka record");
    }

    public static InboundEnvelope http(String messageId, String payload, Map<String, JsonNode> attributes) {
        String id = messageId == null || messageId.isBlank() ? UUID.randomUUID().toString() : messageId.strip();
        return new InboundEnvelope(id, Source.HTTP, "application/json", payload, attributes, Map.of(), null, Instant.now());
    }

    static InboundEnvelope upload(byte[] bytes) {
        if (bytes.length > MAX_PAYLOAD_BYTES) throw new IllegalArgumentException("Oversized payload");
        String payload = InboundPayload.decode(bytes);
        if (payload.isBlank()) throw new IllegalArgumentException("Empty payload");
        return new InboundEnvelope(UUID.randomUUID().toString(), Source.MANUAL, "text/plain",
                payload, Map.of(), Map.of(), null, Instant.now());
    }
}
