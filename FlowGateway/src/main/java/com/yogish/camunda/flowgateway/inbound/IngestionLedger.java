package com.yogish.camunda.flowgateway.inbound;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.yogish.camunda.flowgateway.error.FailureCode;
import com.yogish.camunda.flowgateway.error.GatewayException;
import java.time.OffsetDateTime;
import java.util.*;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.http.HttpStatus;

/** Short database transactions own state/leases. All engine calls occur outside them. */
@Repository
class IngestionLedger {
    enum Status {
        RECEIVED, DISPATCHING, RETRY_PENDING, UNKNOWN_RETRY_SCHEDULED, ACCEPTED,
        SYSTEM_REJECTED, MANUAL_REVIEW_REQUIRED, OPERATOR_CONFIRMED, OPERATOR_REJECTED
    }
    enum Decision { DISPATCH, RECONCILE, WAIT, ACK }
    record Entry(String id, long profileId, String profileName, String cluster, String group, String topic,
                 String payloadHash, String workflow, Integer version, String message, int messageVersion,
                 Status status, int dispatchAttempts, int reconciliationAttempts, long initialDelayMs,
                 long maxDelayMs, long reviewAfterMs, OffsetDateTime nextCheckAt, OffsetDateTime reviewDeadline, OffsetDateTime manualReviewAt,
                 String instanceKey, String failureCode, String failureReason, String technicalDetail,
                 String operatorReason, OffsetDateTime createdAt, OffsetDateTime updatedAt, OffsetDateTime resolvedAt,
                 boolean leaseActive) {}
    record Claim(Decision decision, Entry entry, UUID token, boolean duplicate) {
        Claim(Decision decision,Entry entry,UUID token) { this(decision,entry,token,false); }
    }
    record Receipt(String topic, int partition, String offset, long recordTimestamp) {}
    record Header(String name, String valueBase64) {}
    private static final String SELECT="select *, coalesce(lease_expires_at>now(),false) as lease_active from ingestion_record ";
    private static final RowMapper<Entry> ROW=(rs,i)->new Entry(rs.getString("ingestion_id").strip(),
            rs.getLong("profile_id"),rs.getString("profile_name"),rs.getString("cluster_name"),rs.getString("consumer_group"),
            rs.getString("topic"),rs.getString("payload_hash").strip(),rs.getString("workflow"),
            rs.getObject("workflow_version",Integer.class),rs.getString("message_name"),rs.getInt("message_version"),
            Status.valueOf(rs.getString("status")),rs.getInt("dispatch_attempts"),rs.getInt("reconciliation_attempts"),
            rs.getLong("initial_delay_ms"),rs.getLong("max_delay_ms"),rs.getLong("review_after_ms"),
            rs.getObject("next_check_at",OffsetDateTime.class),rs.getObject("review_deadline",OffsetDateTime.class),rs.getObject("manual_review_at",OffsetDateTime.class),
            rs.getString("process_instance_key"),rs.getString("failure_code"),rs.getString("failure_reason"),
            rs.getString("technical_detail"),rs.getString("operator_reason"),rs.getObject("created_at",OffsetDateTime.class),
            rs.getObject("updated_at",OffsetDateTime.class),rs.getObject("resolved_at",OffsetDateTime.class),rs.getBoolean("lease_active"));
    private final JdbcTemplate db;
    private final TransactionTemplate tx;
    private final RecoveryPolicyStore policies;
    private final RecoveryLimits limits;
    private final ObjectMapper json=new ObjectMapper();

    IngestionLedger(JdbcTemplate db, PlatformTransactionManager manager, RecoveryPolicyStore policies, RecoveryLimits limits) {
        this.db=db; this.tx=new TransactionTemplate(manager); this.policies=policies; this.limits=limits;
    }

    Claim claim(RuntimeProfile route, RuntimeProfile.KafkaSource source, ConsumerRecord<byte[],byte[]> record,
                boolean legacyPending) {
        return tx.execute(s -> {
            // Shared lock allows normal claims concurrently, and serializes against policy changes.
            var active=db.query("select active from inbound_profile where id=? for share",(rs,i)->rs.getBoolean(1),route.id());
            if(active.isEmpty() || !active.getFirst()) throw new GatewayException(FailureCode.PROFILE_UNAVAILABLE);
            String physical=IngestionIdentity.physical(route.id(),source,record);
            String payloadHash=IngestionIdentity.payload(record.value());
            var existing=db.query("select ingestion_id from ingestion_receipt where record_id=?",
                    (rs,i)->rs.getString(1).strip(),physical).stream().findFirst();
            if(existing.isPresent()) {
                Entry entry=lock(existing.get());
                if(!entry.payloadHash().equals(payloadHash))
                    throw new IllegalStateException("Kafka record identity changed; do not acknowledge");
                return claimExisting(entry);
            }
            RecoveryPolicy p=policies.get(route.id());
            String id=physical;
            GatewayException validation=null;
            try {
                KafkaMessageAdapter.validate(record);
                id=IngestionIdentity.canonical(route.id(),source,record,p);
            } catch(GatewayException failure) { validation=failure; }
            if(legacyPending) {
                id=physical;
                validation=new GatewayException(FailureCode.LEGACY_OUTCOME_UNKNOWN);
            }
            insert(route,source,record,id,payloadHash,p);
            Entry entry=lock(id);
            if(!entry.payloadHash().equals(payloadHash)) {
                // Conflicting payload for the same business ID gets a distinct terminal physical record.
                id=physical;
                insert(route,source,record,id,payloadHash,p);
                entry=lock(id);
                validation=new GatewayException(FailureCode.EVENT_ID_CONFLICT);
            }
            // Same physical offset can be observed concurrently during reassignment.
            db.update("""
                    insert into ingestion_receipt(record_id,ingestion_id,profile_id,cluster_name,consumer_group,
                    topic,partition_number,record_offset,record_timestamp,payload_hash)
                    values(?,?,?,?,?,?,?,?,?,?) on conflict(record_id) do nothing
                    """,physical,id,route.id(),source.cluster(),source.groupId(),record.topic(),record.partition(),
                    record.offset(),record.timestamp(),payloadHash);
            String mapped=db.queryForObject("select ingestion_id from ingestion_receipt where record_id=?",String.class,physical).strip();
            if(!mapped.equals(id)) throw new IllegalStateException("Receipt identity conflict");
            if(validation!=null && entry.status()==Status.RECEIVED) {
                saveFailure(id, null, record, validation, legacyPending?Status.MANUAL_REVIEW_REQUIRED:Status.SYSTEM_REJECTED);
                return new Claim(Decision.ACK,lock(id),null);
            }
            return claimExisting(entry);
        });
    }

    private void insert(RuntimeProfile route,RuntimeProfile.KafkaSource source,ConsumerRecord<byte[],byte[]> record,
                        String id,String hash,RecoveryPolicy p) {
        var a=(RuntimeProfile.DirectStart)route.action();
        db.update("""
                insert into ingestion_record(ingestion_id,profile_id,profile_name,cluster_name,consumer_group,topic,
                payload_hash,workflow,workflow_version,message_name,message_version,status,initial_delay_ms,max_delay_ms,review_after_ms)
                values(?,?,?,?,?,?,?,?,?,?,?,'RECEIVED',?,?,?) on conflict(ingestion_id) do nothing
                """,id,route.id(),route.name(),source.cluster(),source.groupId(),record.topic(),hash,a.workflow(),a.version(),
                route.message().name(),route.message().version(),p.initialDelayMs(),p.maxDelayMs(),p.reviewAfterMs());
    }
    private Entry lock(String id) {
        return db.queryForObject(SELECT+"where ingestion_id=? for update",ROW,id);
    }
    private Claim claimExisting(Entry e) {
        if(e.status()==Status.DISPATCHING && e.leaseActive()) return new Claim(Decision.WAIT,e,null,true);
        Decision decision=switch(e.status()) {
            case RECEIVED, RETRY_PENDING -> Decision.DISPATCH;
            case DISPATCHING -> Decision.RECONCILE;
            default -> Decision.ACK;
        };
        if(decision==Decision.ACK) return new Claim(decision,e,null,true);
        UUID token=UUID.randomUUID();
        db.update("""
                update ingestion_record set status='DISPATCHING',lease_token=?,lease_expires_at=now()+(? * interval '1 millisecond'),
                  dispatch_attempts=dispatch_attempts+?,updated_at=now() where ingestion_id=?
                """,token,decision==Decision.DISPATCH?limits.dispatchLease:limits.reconciliationLease,
                decision==Decision.DISPATCH?1:0,e.id());
        return new Claim(decision,lock(e.id()),token,e.status()!=Status.RECEIVED);
    }

    /** No search on the normal path. Handoff commits the raw record and due time atomically. */
    void handoff(Claim c,ConsumerRecord<byte[],byte[]> record,GatewayException failure) {
        tx.executeWithoutResult(s -> {
            requireOwned(c,Status.DISPATCHING);
            saveFailure(c.entry().id(),c.token(),record,failure,Status.UNKNOWN_RETRY_SCHEDULED);
        });
    }
    void manual(Claim c,ConsumerRecord<byte[],byte[]> record,GatewayException failure) {
        tx.executeWithoutResult(s -> {
            requireOwned(c,Status.DISPATCHING);
            saveFailure(c.entry().id(),c.token(),record,failure,Status.MANUAL_REVIEW_REQUIRED);
            db.update("update ingestion_record set technical_detail='Multiple matching instances' where ingestion_id=?",c.entry().id());
        });
    }
    void retry(Claim c,ConsumerRecord<byte[],byte[]> record,GatewayException failure) {
        tx.executeWithoutResult(s -> {
            requireOwned(c,Status.DISPATCHING);
            saveFailure(c.entry().id(),c.token(),record,failure,Status.RETRY_PENDING);
        });
    }
    void reject(Claim c,ConsumerRecord<byte[],byte[]> record,GatewayException failure) {
        tx.executeWithoutResult(s -> {
            requireOwned(c,Status.DISPATCHING);
            saveFailure(c.entry().id(),c.token(),record,failure,Status.SYSTEM_REJECTED);
        });
    }
    private void saveFailure(String id,UUID token,ConsumerRecord<byte[],byte[]> record,GatewayException failure,Status status) {
        String headers=serializeHeaders(record);
        boolean unknown=status==Status.UNKNOWN_RETRY_SCHEDULED;
        boolean terminal=status==Status.SYSTEM_REJECTED || status==Status.MANUAL_REVIEW_REQUIRED;
        int updated=db.update("""
                update ingestion_record set status=?,failure_code=?,failure_reason=?,technical_detail=?,
                failed_payload=?,failed_key=?,failed_headers=cast(? as jsonb),failed_record_timestamp=?,
                lease_token=null,lease_expires_at=null,updated_at=now(),
                next_check_at=case when ? then now()+(initial_delay_ms * interval '1 millisecond') else null end,
                review_deadline=case when ? then coalesce(review_deadline,now()+(review_after_ms * interval '1 millisecond')) else review_deadline end,
                manual_review_at=case when ? then coalesce(manual_review_at,now()) else manual_review_at end,
                resolved_at=case when ? then now() else null end
                where ingestion_id=? and lease_token is not distinct from cast(? as uuid)
                """,status.name(),failure.code().name(),failure.code().message(),failure.detail(),record.value(),record.key(),
                headers,record.timestamp(),unknown,unknown,status==Status.MANUAL_REVIEW_REQUIRED,terminal && status==Status.SYSTEM_REJECTED,id,token);
        if(updated!=1) throw new IllegalStateException("Ingestion ownership lost");
    }
    private String serializeHeaders(ConsumerRecord<byte[],byte[]> r) {
        List<Header> h=new ArrayList<>();
        r.headers().forEach(x->h.add(new Header(x.key(),x.value()==null?null:Base64.getEncoder().encodeToString(x.value()))));
        try { return json.writeValueAsString(h); }
        catch(Exception failure) { throw new IllegalStateException("Cannot persist Kafka header snapshot"); }
    }
    private Entry requireOwned(Claim c,Status status) {
        // Token is a fencing check; expiry permits another worker to claim, not stale updates.
        var entries=db.query(SELECT+"where ingestion_id=? and lease_token=? and status=? and lease_expires_at>now() for update",
                ROW,c.entry().id(),c.token(),status.name());
        if(entries.isEmpty()) throw new IllegalStateException("Ingestion ownership lost");
        return entries.getFirst();
    }

    void accepted(Claim c,long instanceKey) {
        if(instanceKey<=0) throw new IllegalArgumentException("Expected positive process instance key");
        tx.executeWithoutResult(s -> {
            Entry e=requireOwned(c,c.decision()==Decision.RECONCILE && c.entry().status()==Status.UNKNOWN_RETRY_SCHEDULED
                    ?Status.UNKNOWN_RETRY_SCHEDULED:Status.DISPATCHING);
            accept(e,instanceKey,Status.ACCEPTED,null);
        });
    }
    private void accept(Entry e,long key,Status status,String reason) {
        db.update("""
                insert into connection_profile_instance(profile_type,profile_id,process_instance_key)
                values ('KAFKA',?,?) on conflict(process_instance_key) do nothing
                """,e.profileId(),key);
        db.update("""
                update ingestion_record set status=?,process_instance_key=?,operator_reason=?,
                lease_token=null,lease_expires_at=null,next_check_at=null,resolved_at=now(),updated_at=now()
                where ingestion_id=?
                """,status.name(),key,reason,e.id());
    }

    Optional<Claim> claimDue() {
        return tx.execute(s -> {
            var due=db.query(SELECT+"""
                    where status='UNKNOWN_RETRY_SCHEDULED' and next_check_at<=now()
                    and (lease_expires_at is null or lease_expires_at<=now())
                    order by next_check_at,ingestion_id limit 1 for update skip locked
                    """,ROW);
            if(due.isEmpty()) return Optional.empty();
            var e=due.getFirst(); UUID token=UUID.randomUUID();
            db.update("""
                    update ingestion_record set lease_token=?,lease_expires_at=now()+(? * interval '1 millisecond'),
                    reconciliation_attempts=reconciliation_attempts+1,updated_at=now() where ingestion_id=?
                    """,token,limits.reconciliationLease,e.id());
            return Optional.of(new Claim(Decision.RECONCILE,lock(e.id()),token));
        });
    }
    /** Returns true if manual review was durably entered. A miss is never permission to resend. */
    boolean unresolved(Claim c,boolean multiple,String detail) {
        return Boolean.TRUE.equals(tx.execute(s->{
            var e=requireOwned(c,Status.UNKNOWN_RETRY_SCHEDULED);
            boolean expired=Boolean.TRUE.equals(db.queryForObject("select review_deadline<=now() from ingestion_record where ingestion_id=?",
                    Boolean.class,e.id()));
            if(multiple || expired) {
                db.update("""
                        update ingestion_record set status='MANUAL_REVIEW_REQUIRED',technical_detail=?,manual_review_at=coalesce(manual_review_at,now()),
                        lease_token=null,lease_expires_at=null,next_check_at=null,updated_at=now() where ingestion_id=?
                        """,multiple?"Multiple matching instances":detail,e.id());
                return true;
            }
            long factor=1L<<Math.min(20,e.reconciliationAttempts());
            long ceiling=Math.min(e.maxDelayMs(),e.initialDelayMs()*factor);
            long floor=Math.max(e.initialDelayMs(),ceiling-ceiling/5);
            long delay=java.util.concurrent.ThreadLocalRandom.current().nextLong(floor,ceiling+1);
            db.update("""
                    update ingestion_record set next_check_at=least(review_deadline,now()+(? * interval '1 millisecond')),
                    technical_detail=?,lease_token=null,lease_expires_at=null,updated_at=now() where ingestion_id=?
                    """,delay,detail,e.id());
            return false;
        }));
    }

    boolean hasReceipt(String physical) {
        return Boolean.TRUE.equals(db.queryForObject("select exists(select 1 from ingestion_receipt where record_id=?)",Boolean.class,physical));
    }
    Optional<Entry> get(long profile,String id) {
        return db.query(SELECT+"where profile_id=? and ingestion_id=?",ROW,profile,id).stream().findFirst();
    }
    List<Entry> list(long profile,boolean failuresOnly,OffsetDateTime before,String beforeId,int limit) {
        return db.query(SELECT+"where profile_id=? "+(failuresOnly?"and failure_code is not null ":"")+
                "and (created_at,ingestion_id)<(?,cast(? as char(64))) order by created_at desc,ingestion_id desc limit ?",
                ROW,profile,before,beforeId,limit);
    }
    List<Entry> list(long profile,boolean failuresOnly,Status status,String query,
                     OffsetDateTime before,String beforeId,int limit) {
        String sql=SELECT+"where profile_id=? "+(failuresOnly?"and failure_code is not null ":"")+
                "and (cast(? as varchar) is null or status=?) "+
                "and (cast(? as varchar) is null or ingestion_id like '%'||?||'%' or coalesce(failure_code,'') ilike '%'||?||'%' "+
                "or coalesce(failure_reason,'') ilike '%'||?||'%' or workflow ilike '%'||?||'%') "+
                "and (created_at,ingestion_id)<(?,cast(? as char(64))) order by created_at desc,ingestion_id desc limit ?";
        String statusValue=status==null?null:status.name();
        return db.query(sql,ROW,profile,statusValue,statusValue,query,query,query,query,query,before,beforeId,limit);
    }
    record Summary(long total,long failed,long accepted,long pending,long manualReview) {}
    Summary summary(long profile) {
        return db.queryForObject("""
                select count(*) as total,
                  count(*) filter (where failure_code is not null) as failed,
                  count(*) filter (where status in ('ACCEPTED','OPERATOR_CONFIRMED')) as accepted,
                  count(*) filter (where status in ('RECEIVED','DISPATCHING','RETRY_PENDING','UNKNOWN_RETRY_SCHEDULED')) as pending,
                  count(*) filter (where status='MANUAL_REVIEW_REQUIRED') as manual_review
                from ingestion_record where profile_id=?
                """,(rs,i)->new Summary(rs.getLong("total"),rs.getLong("failed"),rs.getLong("accepted"),
                rs.getLong("pending"),rs.getLong("manual_review")),profile);
    }
    List<Receipt> receipts(String id,int limit) {
        return db.query("""
                select topic,partition_number,record_offset,record_timestamp from ingestion_receipt
                where ingestion_id=? order by received_at,record_id limit ?
                """,(rs,i)->new Receipt(rs.getString(1),rs.getInt(2),rs.getString(3),rs.getLong(4)),id,limit);
    }
    void operator(long profile,String id,Long instanceKey,String reason) {
        tx.executeWithoutResult(s->{
            var matches=db.query(SELECT+"where profile_id=? and ingestion_id=? for update",ROW,profile,id);
            if(matches.isEmpty()) throw new ResponseStatusException(HttpStatus.NOT_FOUND,"Ingestion not found");
            var e=matches.getFirst();
            boolean resolvable=e.status()==Status.MANUAL_REVIEW_REQUIRED
                    || (instanceKey==null && e.status()==Status.RETRY_PENDING);
            if(!resolvable || e.leaseActive())
                throw new ResponseStatusException(HttpStatus.CONFLICT,"Only manual-review or definitively rejected pending entries can be resolved");
            if(instanceKey!=null) accept(e,instanceKey,Status.OPERATOR_CONFIRMED,reason);
            else db.update("""
                    update ingestion_record set status='OPERATOR_REJECTED',operator_reason=?,resolved_at=now(),
                    updated_at=now(),next_check_at=null,lease_token=null,lease_expires_at=null where ingestion_id=?
                    """,reason,id);
        });
    }
}
