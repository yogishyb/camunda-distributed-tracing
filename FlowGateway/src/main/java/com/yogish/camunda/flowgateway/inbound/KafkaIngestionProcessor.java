package com.yogish.camunda.flowgateway.inbound;

import com.yogish.camunda.flowgateway.error.FailureCode;
import com.yogish.camunda.flowgateway.error.GatewayException;
import com.yogish.camunda.flowgateway.inbound.KafkaDeadLetterStore.RecordKey;
import com.yogish.camunda.flowgateway.inbound.KafkaDeadLetterStore.State;
import com.yogish.camunda.flowgateway.workflow.WorkflowEngine;
import java.util.concurrent.ConcurrentHashMap;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ResponseStatusException;

/** Returning normally authorizes the Kafka record offset to commit; throwing keeps it uncommitted. */
@Slf4j
@Component
class KafkaIngestionProcessor {
    private final RuntimeProfileResolver resolver;
    private final KafkaMessageAdapter adapter;
    private final KafkaDeadLetterStore failures;

    // Narrow process-local guard: if a previously failing start succeeds but recording that recovery
    // fails, retry the DB write rather than sending the already-confirmed command again in this JVM.
    // This is NOT crash-safe idempotency; a crash or reassignment can still lead to replay.
    private final ConcurrentHashMap<RecordKey, Long> confirmedRecoveries = new ConcurrentHashMap<>();

    KafkaIngestionProcessor(RuntimeProfileResolver resolver, KafkaMessageAdapter adapter, KafkaDeadLetterStore failures) {
        this.resolver = resolver;
        this.adapter = adapter;
        this.failures = failures;
    }

    void consume(Profile listenerProfile, RuntimeProfile.KafkaSource source, ConsumerRecord<byte[],byte[]> record) {
        var key = RecordKey.of(listenerProfile.id(), source, record);
        Long confirmed = confirmedRecoveries.get(key);
        if (confirmed != null) {
            recordRecovery(key, confirmed);
            return;
        }
        // Fail closed if the DB cannot be read. Rejected, discarded and recovered rows
        // already have a durable disposition; replay must not issue another workflow command.
        var previous = failures.state(key);
        if (previous.isPresent() && previous.get().terminal()) return;

        RuntimeProfile route = null;
        WorkflowEngine.StartResult result;
        try {
            route = resolver.resolveKafka(listenerProfile.id());
            if (!source.equals(route.source())) throw new GatewayException(FailureCode.PROFILE_SOURCE_CHANGED);
            result = adapter.start(route, record);
        } catch (RuntimeException failure) {
            GatewayException classified = classify(failure);
            var action = route != null && route.action() instanceof RuntimeProfile.DirectStart direct
                    ? direct : new RuntimeProfile.DirectStart(listenerProfile.workflow(), listenerProfile.workflowVersion());
            State state = failures.recordFailure(key, route == null ? listenerProfile.name() : route.name(),
                    action.workflow(), action.version(), record, classified);
            if (!state.terminal()) throw new RetryPendingException(classified.code());
            log.warn("Kafka record disposition {} for profile {}, topic {}, partition {}, offset {} ({})",
                    state, key.profileId(), key.topic(), key.partition(), key.offset(), classified.code());
            return; // terminal failure persisted; record offset may now commit.
        }

        if (previous.isPresent()) {
            confirmedRecoveries.put(key, result.instanceKey());
            recordRecovery(key, result.instanceKey());
        }
    }

    private void recordRecovery(RecordKey key, long instanceKey) {
        failures.recovered(key, instanceKey);
        confirmedRecoveries.remove(key, instanceKey);
    }

    private static GatewayException classify(RuntimeException failure) {
        if (failure instanceof GatewayException gateway) return gateway;
        if (failure instanceof ResponseStatusException) return new GatewayException(FailureCode.PROFILE_UNAVAILABLE);
        if (failure instanceof DataAccessException) return new GatewayException(FailureCode.DATABASE_UNAVAILABLE);
        return new GatewayException(FailureCode.INTERNAL_ERROR);
    }

    static final class RetryPendingException extends RuntimeException {
        RetryPendingException(FailureCode code) { super(code.name()); }
    }
}
