package com.yogish.camunda.starterservice.inbound;

import jakarta.annotation.PreDestroy;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.*;
import org.springframework.stereotype.Component;
import org.springframework.util.backoff.FixedBackOff;

@Slf4j
@Component
class InboundListeners {
    private final ProfileStore store;
    private final Clusters clusters;
    private final KafkaWorkflowStarter starter;
    private final Map<Long, KafkaMessageListenerContainer<byte[],byte[]>> listeners = new ConcurrentHashMap<>();
    private final Set<Long> retrying = ConcurrentHashMap.newKeySet();

    InboundListeners(ProfileStore store, Clusters clusters, KafkaWorkflowStarter starter) {
        this.store = store;
        this.clusters = clusters;
        this.starter = starter;
    }

    @EventListener(ApplicationReadyEvent.class)
    synchronized void restore() {
        for (Profile p : store.profiles(null)) {
            if (!p.active()) continue;
            try { listen(p); }
            catch (RuntimeException failure) {
                log.error("Cannot restore profile {} ({})", p.id(), failure.getClass().getSimpleName());
            }
        }
    }

    String status(Profile p) {
        if (!p.active()) return "Inactive";
        var listener = listeners.get(p.id());
        if (listener == null || !listener.isRunning()) return "Stopped";
        if (retrying.contains(p.id())) return "Retrying";
        var partitions = listener.getAssignedPartitions();
        return partitions == null || partitions.isEmpty() ? "Waiting" : "Listening";
    }

    synchronized void setActive(long id, boolean active) {
        Profile p = store.get(id);
        if (active) {
            clusters.address(p.cluster());
            store.activate(id, true);
            try { listen(p); }
            catch (RuntimeException failure) {
                store.activate(id, false);
                throw failure;
            }
        } else {
            store.activate(id, false);
            var listener = listeners.remove(id);
            if (listener != null) listener.stop();
            retrying.remove(id);
        }
    }

    private void listen(Profile p) {
        var current = listeners.get(p.id());
        if (current != null && current.isRunning()) return;
        Map<String,Object> settings = Map.of(
                "bootstrap.servers", clusters.address(p.cluster()), "group.id", p.groupId(),
                "enable.auto.commit", false, "auto.offset.reset", "earliest",
                "allow.auto.create.topics", false, "max.poll.records", 1);
        var factory = new DefaultKafkaConsumerFactory<>(settings, new ByteArrayDeserializer(), new ByteArrayDeserializer());
        var props = new ContainerProperties(p.topic());
        props.setAckMode(ContainerProperties.AckMode.RECORD);
        props.setMessageListener((MessageListener<byte[],byte[]>) record -> {
            try {
                Profile route = store.get(p.id());
                if (!route.active()) throw new IllegalStateException("Profile disabled");
                starter.start(route, record);
                retrying.remove(p.id());
            } catch (RuntimeException failure) {
                if (retrying.add(p.id())) log.warn("Retrying profile {}, partition {}, offset {} ({})",
                        p.id(), record.partition(), record.offset(), failure.getClass().getSimpleName());
                throw new IllegalStateException("Workflow start failed");
            }
        });
        var container = new KafkaMessageListenerContainer<>(factory, props);
        container.setBeanName("inbound-" + p.id());
        container.setCommonErrorHandler(new DefaultErrorHandler(new FixedBackOff(5000, FixedBackOff.UNLIMITED_ATTEMPTS)));
        container.start();
        listeners.put(p.id(), container);
    }

    @PreDestroy
    synchronized void close() {
        listeners.values().forEach(KafkaMessageListenerContainer::stop);
        listeners.clear();
        retrying.clear();
    }
}
