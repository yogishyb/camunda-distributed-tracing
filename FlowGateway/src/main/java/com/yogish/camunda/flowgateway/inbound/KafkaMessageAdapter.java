package com.yogish.camunda.flowgateway.inbound;

import com.yogish.camunda.flowgateway.inbound.ProfileWorkflowStarter.Metadata;
import com.yogish.camunda.flowgateway.inbound.ProfileWorkflowStarter.Message;
import java.time.Instant;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Map;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.stereotype.Component;

/** Maps Kafka transport metadata into the existing profile message contract. */
@Slf4j
@Component
class KafkaMessageAdapter {
    private final ProfileWorkflowStarter starter;

    KafkaMessageAdapter(ProfileWorkflowStarter starter) {
        this.starter = starter;
    }

    void start(Profile profile, ConsumerRecord<byte[],byte[]> record) {
        if (record.value() == null) {
            log.warn("Skipping Kafka tombstone (null value) for profile {}, topic {}, partition {}, offset {}",
                    profile.id(), record.topic(), record.partition(), record.offset());
            return;
        }
        if (record.value().length > InboundPayload.MAX_BYTES)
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
        var metadata = new Metadata(profile.cluster(), record.topic(), record.partition(), record.offset(),
                record.key() == null ? null : Base64.getEncoder().encodeToString(record.key()));
        String id = profile.id() + ":" + record.topic() + ":" + record.partition() + ":" + record.offset();
        var message = new Message(id, profile.name(), profile.messageVersion(), "KAFKA",
                InboundPayload.decode(record.value()), headers, metadata, Instant.now());
        starter.dispatch(profile, message, "KAFKA");
    }

}
