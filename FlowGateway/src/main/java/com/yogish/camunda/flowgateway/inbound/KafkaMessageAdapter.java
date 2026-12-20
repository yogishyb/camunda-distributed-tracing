package com.yogish.camunda.flowgateway.inbound;

import com.yogish.camunda.flowgateway.inbound.InboundEnvelope.KafkaMetadata;
import com.yogish.camunda.flowgateway.inbound.RuntimeProfile.KafkaSource;
import java.time.Instant;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Map;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.stereotype.Component;

/** Maps Kafka transport metadata into the common runtime envelope. */
@Slf4j
@Component
class KafkaMessageAdapter {
    private final RuntimeDispatcher dispatcher;

    KafkaMessageAdapter(RuntimeDispatcher dispatcher) {
        this.dispatcher = dispatcher;
    }

    void start(RuntimeProfile profile, ConsumerRecord<byte[],byte[]> record) {
        if (record.value() == null) {
            log.warn("Skipping Kafka tombstone (null value) for profile {}, topic {}, partition {}, offset {}",
                    profile.id(), record.topic(), record.partition(), record.offset());
            return;
        }
        if (record.value().length > InboundEnvelope.MAX_PAYLOAD_BYTES)
            throw new IllegalArgumentException("Oversized Kafka payload");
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
                InboundPayload.decode(record.value()), Map.of(), headers, metadata, Instant.now());
        dispatcher.start(profile, message);
    }

}
