package com.yogish.camunda.flowgateway.inbound;

import com.yogish.camunda.flowgateway.inbound.InboundEnvelope.KafkaMetadata;
import com.yogish.camunda.flowgateway.error.FailureCode;
import com.yogish.camunda.flowgateway.error.GatewayException;
import com.yogish.camunda.flowgateway.workflow.WorkflowEngine;
import com.yogish.camunda.flowgateway.inbound.RuntimeProfile.KafkaSource;
import java.time.Instant;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.stereotype.Component;

/** Maps Kafka transport metadata into the common runtime envelope. */
@Component
class KafkaMessageAdapter {
    private final RuntimeDispatcher dispatcher;

    KafkaMessageAdapter(RuntimeDispatcher dispatcher) {
        this.dispatcher = dispatcher;
    }

    static String validate(ConsumerRecord<byte[],byte[]> record) {
        if (record.value() == null) throw new GatewayException(FailureCode.NULL_PAYLOAD);
        if (record.value().length > InboundEnvelope.MAX_PAYLOAD_BYTES)
            throw new GatewayException(FailureCode.PAYLOAD_TOO_LARGE);
        String payload;
        try {
            payload = InboundPayload.decode(record.value());
        } catch (IllegalArgumentException invalidUtf8) {
            throw new GatewayException(FailureCode.INVALID_UTF8);
        }
        if (payload.isBlank()) throw new GatewayException(FailureCode.EMPTY_PAYLOAD);
        return payload;
    }

    WorkflowEngine.StartResult start(RuntimeProfile profile, ConsumerRecord<byte[],byte[]> record) {
        return start(profile, record, null);
    }

    WorkflowEngine.StartResult start(RuntimeProfile profile, ConsumerRecord<byte[],byte[]> record, String ingestionId) {
        String payload = validate(record);
        Map<String,String> headers = new LinkedHashMap<>();
        record.headers().forEach(h -> {
            if (h.value() != null) {
                try {
                    headers.put(h.key(), InboundPayload.decode(h.value()));
                } catch (IllegalArgumentException binary) {
                    headers.put(h.key(), "base64:" + Base64.getEncoder().encodeToString(h.value()));
                }
            }
        });
        if (!(profile.source() instanceof KafkaSource source)) throw new IllegalArgumentException("Expected Kafka profile");
        var metadata = new KafkaMetadata(source.cluster(), record.topic(), record.partition(), record.offset(),
                record.key() == null ? null : Base64.getEncoder().encodeToString(record.key()));
        String id = profile.id() + ":" + record.topic() + ":" + record.partition() + ":" + record.offset();
        var message = new InboundEnvelope(id, InboundEnvelope.Source.KAFKA, "text/plain",
                payload, Map.of(), headers, metadata, Instant.now());
        return dispatcher.start(profile, message, ingestionId, false);
    }

}
