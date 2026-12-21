package com.yogish.camunda.flowgateway.inbound;

import jakarta.annotation.PreDestroy;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.*;
import org.springframework.stereotype.Component;
import org.springframework.util.backoff.FixedBackOff;

@Slf4j
@Component
class InboundListeners {
    private final ProfileStore store;
    private final Clusters clusters;
    private final KafkaIngestionProcessor processor;
    private final long retryIntervalMs;
    private record Listener(RuntimeProfile.KafkaSource source, String bootstrap,
                            int concurrency, ConcurrentMessageListenerContainer<byte[],byte[]> container) {}
    private final Map<Long, Listener> listeners = new ConcurrentHashMap<>();
    private final Map<Long,Set<org.apache.kafka.common.TopicPartition>> retrying = new ConcurrentHashMap<>();

    InboundListeners(ProfileStore store, Clusters clusters, KafkaIngestionProcessor processor,
                     @Value("${inbound.retry-interval-ms:5000}") long retryIntervalMs) {
        this.store = store;
        this.clusters = clusters;
        this.processor = processor;
        if (retryIntervalMs <= 0) throw new IllegalArgumentException("Retry interval must be positive");
        this.retryIntervalMs = retryIntervalMs;
    }

    String status(Profile p) {
        if (!p.active()) return "Inactive";
        var listener = listeners.get(p.id());
        if (listener == null || !listener.container().isRunning()) return "Stopped";
        if (!retrying.getOrDefault(p.id(),Set.of()).isEmpty()) return "Retrying";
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
                if (!p.active()) store.activate(id, false);
                throw failure;
            }
        } else {
            // A request to a different replica must not pretend it stopped a remote container.
            if (p.active() && !listeners.containsKey(id))
                throw new org.springframework.web.server.ResponseStatusException(
                        org.springframework.http.HttpStatus.CONFLICT, "No local listener; send stop to its owning pod");
            stop(id);
            store.activate(id, false);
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
                && source.equals(current.source()) && bootstrap.equals(current.bootstrap())
                && current.concurrency()==p.concurrency()) return;
        if (current != null) stop(p.id());
        Map<String,Object> settings = Map.of(
                "bootstrap.servers", bootstrap, "group.id", source.groupId(),
                "enable.auto.commit", false, "auto.offset.reset", "earliest",
                "allow.auto.create.topics", false, "max.poll.records", 1);
        var factory = new DefaultKafkaConsumerFactory<>(settings, new ByteArrayDeserializer(), new ByteArrayDeserializer());
        var props = new ContainerProperties(source.topic());
        props.setAckMode(ContainerProperties.AckMode.RECORD);
        props.setMessageListener((MessageListener<byte[],byte[]>) record -> {
            var partition=new org.apache.kafka.common.TopicPartition(record.topic(),record.partition());
            var pending=retrying.computeIfAbsent(p.id(),ignored->ConcurrentHashMap.newKeySet());
            try {
                processor.consume(p, source, record);
                pending.remove(partition);
            } catch (RuntimeException failure) {
                if (pending.add(partition)) log.warn("Retrying profile {}, partition {}, offset {} ({})",
                        p.id(), record.partition(), record.offset(), failure.getClass().getSimpleName());
                throw new IllegalStateException("Workflow start failed");
            }
        });
        var container = new ConcurrentMessageListenerContainer<>(factory, props);
        container.setConcurrency(p.concurrency());
        container.setBeanName("inbound-" + p.id());
        // The processor returns only after successful dispatch or a durable terminal disposition.
        // All thrown errors, including a failure to store the dead letter, must keep the offset uncommitted.
        var errorHandler = new DefaultErrorHandler(new FixedBackOff(retryIntervalMs, FixedBackOff.UNLIMITED_ATTEMPTS));
        errorHandler.setClassifications(Map.of(), true);
        errorHandler.setAckAfterHandle(false);
        errorHandler.setCommitRecovered(false);
        container.setCommonErrorHandler(errorHandler);
        try {
            container.start();
            listeners.put(p.id(), new Listener(source, bootstrap, p.concurrency(), container));
        } catch (RuntimeException failure) {
            container.stop();
            throw failure;
        }
    }

    long localListenerCount() { return listeners.values().stream().filter(l -> l.container().isRunning()).count(); }

    long localConsumerCount() {
        return listeners.values().stream().filter(l->l.container().isRunning())
                .mapToLong(l->l.container().getContainers().size()).sum();
    }

    double localMaxConsumerLag() {
        return listeners.values().stream().filter(l->l.container().isRunning())
                .flatMap(l->l.container().metrics().values().stream())
                .flatMap(m->m.entrySet().stream())
                .filter(e->e.getKey().name().equals("records-lag-max")
                        && e.getKey().group().equals("consumer-fetch-manager-metrics")
                        && e.getValue().metricValue() instanceof Number)
                .mapToDouble(e->((Number)e.getValue().metricValue()).doubleValue())
                .filter(v->Double.isFinite(v)&&v>=0).max().orElse(Double.NaN);
    }

    @PreDestroy
    synchronized void close() {
        for (Long id : new ArrayList<>(listeners.keySet())) stop(id);
    }
}
