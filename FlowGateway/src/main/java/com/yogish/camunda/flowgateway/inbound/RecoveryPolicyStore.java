package com.yogish.camunda.flowgateway.inbound;

import java.util.Objects;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.http.HttpStatus;

@Repository
class RecoveryPolicyStore {
    private final JdbcTemplate db;
    private final RecoveryLimits limits;
    private final TransactionTemplate tx;
    RecoveryPolicyStore(JdbcTemplate db, RecoveryLimits limits, PlatformTransactionManager manager) {
        this.db=db; this.limits=limits; this.tx=new TransactionTemplate(manager);
    }
    RecoveryPolicy get(long id) {
        return db.query("select * from kafka_ingestion_policy where profile_id=?", (rs,i) ->
                new RecoveryPolicy(RecoveryPolicy.Mode.valueOf(rs.getString("deduplication")),
                        rs.getString("id_source")==null ? null : RecoveryPolicy.IdSource.valueOf(rs.getString("id_source")),
                        rs.getString("id_selector"), rs.getLong("initial_delay_ms"), rs.getLong("max_delay_ms"),
                        rs.getLong("review_after_ms")), id).stream().findFirst().orElseGet(limits::defaults);
    }
    void put(long id, RecoveryPolicy p) {
        limits.validate(p);
        tx.executeWithoutResult(s -> {
            var active=db.query("select active from inbound_profile where id=? for update", (rs,i)->rs.getBoolean(1),id);
            if (active.isEmpty()) throw new ResponseStatusException(HttpStatus.NOT_FOUND,"Profile missing");
            if (active.getFirst()) throw new ResponseStatusException(HttpStatus.CONFLICT,"Deactivate profile before editing recovery policy");
            var old=get(id);
            boolean dedupChanged=old.deduplication()!=p.deduplication() || old.idSource()!=p.idSource()
                    || !Objects.equals(old.idSelector(),p.idSelector());
            if (dedupChanged && Boolean.TRUE.equals(db.queryForObject(
                    "select exists(select 1 from ingestion_record where profile_id=?)",Boolean.class,id)))
                throw new ResponseStatusException(HttpStatus.CONFLICT,"Deduplication identity is immutable after first ingestion; create a new profile");
            db.update("""
                    insert into kafka_ingestion_policy(profile_id,deduplication,id_source,id_selector,initial_delay_ms,max_delay_ms,review_after_ms)
                    values (?,?,?,?,?,?,?) on conflict(profile_id) do update set deduplication=excluded.deduplication,
                    id_source=excluded.id_source,id_selector=excluded.id_selector,initial_delay_ms=excluded.initial_delay_ms,
                    max_delay_ms=excluded.max_delay_ms,review_after_ms=excluded.review_after_ms
                    """,id,p.deduplication().name(),p.idSource()==null?null:p.idSource().name(),p.idSelector(),
                    p.initialDelayMs(),p.maxDelayMs(),p.reviewAfterMs());
        });
    }
}
