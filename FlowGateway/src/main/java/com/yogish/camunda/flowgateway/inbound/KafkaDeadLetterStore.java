package com.yogish.camunda.flowgateway.inbound;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.yogish.camunda.flowgateway.error.GatewayException;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Optional;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

/** Durable, transport-qualified Kafka failure history. No payload or header bytes are returned by read APIs. */
@Repository
class KafkaDeadLetterStore {
    enum State {
        RETRY_PENDING, REJECTED, RECOVERED, DISCARDED;
        boolean terminal() { return this != RETRY_PENDING; }
    }

    record RecordKey(long profileId, String cluster, String group, String topic, int partition, long offset) {
        static RecordKey of(long profileId, RuntimeProfile.KafkaSource source, ConsumerRecord<byte[],byte[]> record) {
            return new RecordKey(profileId, source.cluster(), source.groupId(), record.topic(), record.partition(), record.offset());
        }
        Object[] arguments() { return new Object[]{profileId, cluster, group, topic, partition, offset}; }
    }

    record Failure(String id, String profileId, String profileName, String cluster, String consumerGroup,
                   String topic, int partition, String offset, long recordTimestamp, Integer payloadBytes,
                   String workflow, Integer workflowVersion, String code, String reason, String technicalDetail,
                   boolean retryable, boolean outcomeUnknown, State state, long failureAttempts,
                   OffsetDateTime firstFailedAt, OffsetDateTime lastFailedAt, OffsetDateTime resolvedAt,
                   String processInstanceKey, String operatorReason) {}

    private record HeaderSnapshot(String name, String valueBase64) {}
    private static final String IDENTITY = "profile_id=? and cluster_name=? and consumer_group=? and topic=? and partition_number=? and record_offset=?";
    private static final String SUMMARY = """
            select id, profile_id, profile_name, cluster_name, consumer_group, topic, partition_number,
              record_offset, record_timestamp, octet_length(payload) as payload_bytes, workflow, workflow_version,
              failure_code, reason, technical_detail, retryable, outcome_unknown, state, failure_attempts,
              first_failed_at, last_failed_at, resolved_at, process_instance_key, operator_reason
            from kafka_dead_letter
            """;
    private static final RowMapper<Failure> ROW = (rs, i) -> new Failure(rs.getString("id"),
            rs.getString("profile_id"), rs.getString("profile_name"), rs.getString("cluster_name"),
            rs.getString("consumer_group"), rs.getString("topic"), rs.getInt("partition_number"),
            rs.getString("record_offset"), rs.getLong("record_timestamp"), rs.getObject("payload_bytes", Integer.class),
            rs.getString("workflow"), rs.getObject("workflow_version", Integer.class),
            rs.getString("failure_code"), rs.getString("reason"), rs.getString("technical_detail"),
            rs.getBoolean("retryable"), rs.getBoolean("outcome_unknown"), State.valueOf(rs.getString("state")),
            rs.getLong("failure_attempts"), rs.getObject("first_failed_at", OffsetDateTime.class),
            rs.getObject("last_failed_at", OffsetDateTime.class), rs.getObject("resolved_at", OffsetDateTime.class),
            rs.getString("process_instance_key"), rs.getString("operator_reason"));

    private final JdbcTemplate db;
    private final ObjectMapper mapper = new ObjectMapper();

    KafkaDeadLetterStore(JdbcTemplate db) { this.db = db; }

    Optional<State> state(RecordKey key) {
        return db.query("select state from kafka_dead_letter where " + IDENTITY,
                (rs, i) -> State.valueOf(rs.getString("state")), key.arguments()).stream().findFirst();
    }

    State recordFailure(RecordKey key, String name, String workflow, Integer version,
                        ConsumerRecord<byte[],byte[]> record, GatewayException failure) {
        var code = failure.code();
        State next = code.retryable() ? State.RETRY_PENDING : State.REJECTED;
        // Atomic insert/update: repeated delivery of the same Kafka offset has one durable row.
        // A terminal disposition (including operator discard) cannot be overwritten by a late failure.
        var states = db.query("""
                insert into kafka_dead_letter(profile_id, profile_name, cluster_name, consumer_group,
                    topic, partition_number, record_offset, record_timestamp, record_key, payload, headers,
                    workflow, workflow_version, failure_code, reason, technical_detail, retryable, outcome_unknown,
                    state, resolved_at)
                values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, cast(? as jsonb), ?, ?, ?, ?, ?, ?, ?, ?,
                    case when ? then null else now() end)
                on conflict (profile_id, cluster_name, consumer_group, topic, partition_number, record_offset)
                do update set profile_name=excluded.profile_name, workflow=excluded.workflow,
                    workflow_version=excluded.workflow_version, failure_code=excluded.failure_code,
                    reason=excluded.reason, technical_detail=excluded.technical_detail,
                    retryable=excluded.retryable, outcome_unknown=excluded.outcome_unknown,
                    state=excluded.state, resolved_at=excluded.resolved_at,
                    failure_attempts=kafka_dead_letter.failure_attempts+1, last_failed_at=now()
                where kafka_dead_letter.state='RETRY_PENDING'
                returning state
                """, (rs, i) -> State.valueOf(rs.getString("state")),
                key.profileId(), name, key.cluster(), key.group(), key.topic(), key.partition(), key.offset(),
                record.timestamp(), record.key(), record.value(), headers(record), workflow, version, code.name(),
                code.message(), failure.detail(), code.retryable(), code.outcomeUnknown(), next.name(), code.retryable());
        return states.stream().findFirst().orElseGet(() -> state(key)
                .orElseThrow(() -> new IllegalStateException("Failure disposition missing")));
    }

    void recovered(RecordKey key, long instanceKey) {
        var args = new Object[]{instanceKey, key.profileId(), key.cluster(), key.group(), key.topic(), key.partition(), key.offset()};
        int updated = db.update("""
                update kafka_dead_letter set state='RECOVERED', resolved_at=now(),
                    process_instance_key=coalesce(process_instance_key, ?)
                """ + "where " + IDENTITY + " and state in ('RETRY_PENDING','DISCARDED','RECOVERED')", args);
        if (updated != 1) throw new IllegalStateException("Cannot record recovery of pending Kafka record");
    }

    List<Failure> page(long profileId, long before, int limit) {
        return db.query(SUMMARY + "where profile_id=? and id<? order by id desc limit ?", ROW,
                profileId, before, limit);
    }

    Optional<Failure> get(long profileId, long id) {
        return db.query(SUMMARY + "where profile_id=? and id=?", ROW, profileId, id).stream().findFirst();
    }

    boolean discard(long profileId, long id, String reason) {
        return db.update("""
                update kafka_dead_letter set state='DISCARDED', operator_reason=?, resolved_at=now()
                where profile_id=? and id=? and state='RETRY_PENDING'
                """, reason, profileId, id) == 1;
    }

    private String headers(ConsumerRecord<byte[],byte[]> record) {
        List<HeaderSnapshot> snapshots = new ArrayList<>();
        record.headers().forEach(header -> snapshots.add(new HeaderSnapshot(header.key(),
                header.value() == null ? null : Base64.getEncoder().encodeToString(header.value()))));
        try {
            return mapper.writeValueAsString(snapshots);
        } catch (JsonProcessingException error) {
            throw new IllegalStateException("Cannot serialize Kafka headers");
        }
    }
}
