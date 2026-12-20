package com.yogish.camunda.flowgateway.inbound;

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
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.util.backoff.FixedBackOff;

@Slf4j
@Component
class InboundListeners {
    private final ProfileStore store;
    private final Clusters clusters;
    private final KafkaMessageAdapter starter;
    private final RuntimeProfileResolver resolver;
    private record Listener(RuntimeProfile.KafkaSource source, String bootstrap,
                            KafkaMessageListenerContainer<byte[],byte[]> container) {}
    private final Map<Long, Listener> listeners = new ConcurrentHashMap<>();
    private final Set<Long> retrying = ConcurrentHashMap.newKeySet();
    private boolean ready;

    InboundListeners(ProfileStore store, Clusters clusters, KafkaMessageAdapter starter, RuntimeProfileResolver resolver) {
        this.store = store;
        this.clusters = clusters;
        this.starter = starter;
        this.resolver = resolver;
    }

    @EventListener(ApplicationReadyEvent.class)
    synchronized void restore() {
        ready = true;
        reconcile();
    }

    @Scheduled(fixedDelayString = "${inbound.reconcile-interval-ms:30000}")
    synchronized void reconcile() {
        if (!ready) return;
        // Read the desired state before making any changes. A database outage must
        // not be interpreted as an empty list of active profiles.
        List<Profile> profiles = store.profiles(null);
        Set<Long> active = new HashSet<>();
        for (Profile p : profiles) {
            if (p.active()) active.add(p.id());
        }
        for (Long id : new ArrayList<>(listeners.keySet())) {
            if (!active.contains(id)) stop(id);
        }
        for (Profile p : profiles) {
            if (!p.active()) continue;
            try { listen(p); }
            catch (RuntimeException failure) {
                log.error("Cannot reconcile profile {} ({})", p.id(), failure.getClass().getSimpleName());
            }
        }
    }

    String status(Profile p) {
        if (!p.active()) return "Inactive";
        var listener = listeners.get(p.id());
        if (listener == null || !listener.container().isRunning()) return "Stopped";
        if (retrying.contains(p.id())) return "Retrying";
        var partitions = listener.container().getAssignedPartitions();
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
            stop(id);
        }
    }

    private void stop(long id) {
        var listener = listeners.get(id);
        if (listener != null) {
            listener.container().stop();
            listeners.remove(id, listener);
        }
        retrying.remove(id);
    }

    private void listen(Profile p) {
        var source = new RuntimeProfile.KafkaSource(p.cluster(), p.topic(), p.groupId());
        var current = listeners.get(p.id());
        if (current != null && !source.equals(current.source())) {
            stop(p.id());
            current = null;
        }
        var bootstrap = clusters.address(source.cluster());
        if (current != null && current.container().isRunning()
                && source.equals(current.source()) && bootstrap.equals(current.bootstrap())) return;
        if (current != null) stop(p.id());
        Map<String,Object> settings = Map.of(
                "bootstrap.servers", bootstrap, "group.id", source.groupId(),
                "enable.auto.commit", false, "auto.offset.reset", "earliest",
                "allow.auto.create.topics", false, "max.poll.records", 1);
        var factory = new DefaultKafkaConsumerFactory<>(settings, new ByteArrayDeserializer(), new ByteArrayDeserializer());
        var props = new ContainerProperties(source.topic());
        props.setAckMode(ContainerProperties.AckMode.RECORD);
        props.setMessageListener((MessageListener<byte[],byte[]>) record -> {
            try {
                RuntimeProfile route = resolver.resolveKafka(p.id());
                // Never reinterpret a record from a stale connection as belonging to the new source.
                if (!source.equals(route.source()))
                    throw new IllegalStateException("Profile source changed; awaiting listener reconciliation");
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
        try {
            container.start();
            listeners.put(p.id(), new Listener(source, bootstrap, container));
        } catch (RuntimeException failure) {
            container.stop();
            throw failure;
        }
    }

    @PreDestroy
    synchronized void close() {
        ready = false;
        for (Long id : new ArrayList<>(listeners.keySet())) stop(id);
    }
}
