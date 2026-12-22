package com.yogish.camunda.flowgateway.inbound;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.yogish.camunda.flowgateway.error.GatewayException;
import com.yogish.camunda.flowgateway.workflow.WorkflowEngine.*;
import java.time.Duration;
import java.util.*;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.server.ResponseStatusException;

/**
 * Optional client-supplied keys for HTTP profile operations. The DB commits a claim before
 * any remote command. Only an explicitly rejected command can be issued again.
 * Direct starts have indexed evidence; publish receipts cannot be inferred from process search.
 */
@Service
public class HttpIdempotency {
    private record Operation(String id,String action,String fingerprint,String workflow,Integer version,
                             String status,boolean active, String resultWorkflow,Integer resultVersion,
                             Long resultKey,String resultMessageId,UUID token) {}
    private static final String SELECT="select *,coalesce(lease_until>now(),false) as active from http_ingestion_operation ";
    private static final RowMapper<Operation> ROW=(r,n)->new Operation(r.getString("operation_id").strip(),
            r.getString("action"),r.getString("fingerprint").strip(),r.getString("workflow"),
            r.getObject("workflow_version",Integer.class),r.getString("status"),r.getBoolean("active"),
            r.getString("result_workflow"),r.getObject("result_version",Integer.class),
            r.getObject("result_key",Long.class),r.getString("result_message_id"),r.getObject("lease_token",UUID.class));
    private final JdbcTemplate db;
    private final TransactionTemplate tx;
    private final RecoveryLimits limits;
    private final RuntimeDispatcher dispatcher;
    private final CamundaIngestionLookup lookup;
    private final GatewayMetrics metrics;
    private final ObjectMapper json=new ObjectMapper().enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS);

    HttpIdempotency(JdbcTemplate db,PlatformTransactionManager manager,RecoveryLimits limits,
                    RuntimeDispatcher dispatcher,CamundaIngestionLookup lookup,GatewayMetrics metrics) {
        this.db=db;this.tx=new TransactionTemplate(manager);this.limits=limits;
        this.dispatcher=dispatcher;this.lookup=lookup;this.metrics=metrics;
    }

    public StartResult start(RuntimeProfile profile,InboundEnvelope envelope,String key) {
        if(key==null) return dispatcher.start(profile,envelope, false);
        validateKey(key);
        String id=IngestionIdentity.hash("HTTP_DIRECT",Long.toString(profile.id()),key);
        var action=(RuntimeProfile.DirectStart)profile.action();
        var op=claim(profile,id,"DIRECT",fingerprint(envelope,"",""),action.workflow(),action.version());
        if(op.status().equals("ACCEPTED"))
            return new StartResult(op.resultKey(),op.resultWorkflow(),op.resultVersion());
        StartResult result;
        try {
            var frozen=new RuntimeProfile(profile.id(),profile.name(),profile.active(),profile.source(),profile.message(),
                    new RuntimeProfile.DirectStart(op.workflow(),op.version()));
            var keyed=new InboundEnvelope(id,envelope.source(),envelope.contentType(),envelope.payload(),envelope.attributes(),
                    envelope.headers(),envelope.sourceMetadata(),envelope.receivedAt());
            result=dispatcher.start(frozen,keyed,id, false);
        } catch(RuntimeException failure) { failed(op,failure); throw failure; }
        // Database error after acknowledgement leaves DISPATCHING; never interpret it as a rejection.
        accepted(op,result.instanceKey(),result.workflowName(),result.workflowVersion(),null);
        return result;
    }

    public MessageReceipt publish(RuntimeProfile profile,InboundEnvelope envelope,String key,String correlation,Duration ttl) {
        if(key==null) return dispatcher.publish(profile,envelope,correlation,ttl);
        validateKey(key);
        String id=IngestionIdentity.hash("HTTP_PUBLISH",Long.toString(profile.id()),key);
        var op=claim(profile,id,"PUBLISH",fingerprint(envelope,correlation,ttl.toString()),null,null);
        if(op.status().equals("ACCEPTED")) return new MessageReceipt(op.resultMessageId(),op.resultKey());
        // Stable message ID supplements, not replaces, the Gateway's durable operation key.
        var keyed=new InboundEnvelope(id,envelope.source(),envelope.contentType(),envelope.payload(),envelope.attributes(),
                envelope.headers(),envelope.sourceMetadata(),envelope.receivedAt());
        MessageReceipt result;
        try { result=dispatcher.publish(profile,keyed,correlation,ttl); }
        catch(RuntimeException failure) { failed(op,failure); throw failure; }
        accepted(op,result.messageKey(),null,null,result.messageId());
        return result;
    }

    public record OperationStatus(String status,String resultKey,String workflow,Integer workflowVersion,String messageId) {}
    public OperationStatus status(long profileId,String action,String key) {
        validateKey(key);
        if(!Set.of("DIRECT","PUBLISH").contains(action)) throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"Expected DIRECT or PUBLISH");
        String id=IngestionIdentity.hash("HTTP_"+action,Long.toString(profileId),key);
        var op=db.query(SELECT+"where profile_id=? and operation_id=?",ROW,profileId,id).stream().findFirst()
                .orElseThrow(()->new ResponseStatusException(HttpStatus.NOT_FOUND,"HTTP operation not found"));
        return new OperationStatus(op.status(),op.resultKey()==null?null:op.resultKey().toString(),
                op.resultWorkflow(),op.resultVersion(),op.resultMessageId());
    }

    private Operation claim(RuntimeProfile profile,String id,String action,String fingerprint,String workflow,Integer version) {
        Operation op=tx.execute(s->{
            UUID token=UUID.randomUUID();
            int inserted=db.update("""
                    insert into http_ingestion_operation(operation_id,profile_id,action,fingerprint,workflow,workflow_version,
                    status,lease_token,lease_until,review_deadline,next_check_at)
                    values(?,?,?,?,?,?,'DISPATCHING',?,now()+(? * interval '1 millisecond'),
                    now()+(? * interval '1 millisecond'),now()+(? * interval '1 millisecond'))
                    on conflict(operation_id) do nothing
                    """,id,profile.id(),action,fingerprint,workflow,version,token,limits.dispatchLease,
                    limits.defaultReview,limits.dispatchLease);
            var current=lock(id);
            if(!current.fingerprint().equals(fingerprint)) throw conflict("Idempotency key reused with a different request");
            if(inserted==1 || current.status().equals("ACCEPTED")) return current;
            if(current.status().equals("RETRY_PENDING")) {
                db.update("""
                        update http_ingestion_operation set status='DISPATCHING',lease_token=?,
                        lease_until=now()+(? * interval '1 millisecond'),review_deadline=now()+(? * interval '1 millisecond'),
                        next_check_at=now()+(? * interval '1 millisecond'),updated_at=now() where operation_id=?
                        """,token,limits.dispatchLease,limits.defaultReview,limits.dispatchLease,id);
                return lock(id);
            }
            if(action.equals("PUBLISH") && current.status().equals("DISPATCHING") && !current.active()) {
                db.update("update http_ingestion_operation set status='MANUAL_REVIEW',lease_token=null,lease_until=null,next_check_at=null where operation_id=?",id);
                return lock(id);
            }
            // Never grant a second dispatch on stale or unknown outcomes.
            return new Operation(current.id(),current.action(),current.fingerprint(),current.workflow(),current.version(),
                    "BLOCKED",current.active(),null,null,null,null,null);
        });
        if(!op.status().equals("ACCEPTED") && !op.status().equals("DISPATCHING"))
            throw conflict("Original operation unresolved or in progress; retry the same key, do not create a new key");
        return op;
    }

    private Operation lock(String id) { return db.queryForObject(SELECT+"where operation_id=? for update",ROW,id); }
    private void accepted(Operation op,long key,String workflow,Integer version,String messageId) {
        if(key<=0) throw new IllegalArgumentException("Invalid accepted result key");
        tx.executeWithoutResult(t->{
            int n=db.update("""
                    update http_ingestion_operation set status='ACCEPTED',result_key=?,result_workflow=?,result_version=?,
                    result_message_id=?,lease_token=null,lease_until=null,next_check_at=null,updated_at=now()
                    where operation_id=? and lease_token=? and lease_until>now() and status in ('DISPATCHING','UNKNOWN')
                    """,key,workflow,version,messageId,op.id(),op.token());
            if(n!=1) throw new IllegalStateException("HTTP operation ownership lost");
            if(op.action().equals("DIRECT")) db.update("""
                    insert into connection_profile_instance(profile_type,profile_id,process_instance_key)
                    select 'HTTP',profile_id,? from http_ingestion_operation where operation_id=?
                    on conflict(process_instance_key) do nothing
                    """,key,op.id());
        });
    }
    private void failed(Operation op,RuntimeException failure) {
        // Only the explicit engine rejection classification permits a new send.
        boolean rejected=failure instanceof GatewayException g && g.code()==com.yogish.camunda.flowgateway.error.FailureCode.CAMUNDA_REJECTED;
        String state=rejected?"RETRY_PENDING":op.action().equals("DIRECT")?"UNKNOWN":"MANUAL_REVIEW";
        int n=db.update("""
                update http_ingestion_operation set status=?,lease_token=null,lease_until=null,updated_at=now(),
                next_check_at=case when ? then now()+(? * interval '1 millisecond') else null end
                where operation_id=? and lease_token=? and lease_until>now() and status='DISPATCHING'
                """,state,state.equals("UNKNOWN"),limits.defaultInitial,op.id(),op.token());
        if(n!=1) throw new IllegalStateException("HTTP operation ownership lost");
    }

    /** One bounded lookup per tick; DB claims coordinate scheduled workers across pods. */
    @Scheduled(fixedDelayString="${inbound.recovery.poll-interval-ms:1000}")
    void reconcile() {
        db.update("""
                update http_ingestion_operation set status='MANUAL_REVIEW',lease_token=null,lease_until=null,
                    next_check_at=null,updated_at=now()
                where action='PUBLISH' and status='DISPATCHING' and lease_until<=now()
                """);
        var claimed=tx.execute(s->{
            var rows=db.query(SELECT+"""
                    where action='DIRECT' and status in ('UNKNOWN','DISPATCHING') and next_check_at<=now()
                      and (lease_until is null or lease_until<=now())
                    order by next_check_at,operation_id limit 1 for update skip locked
                    """,ROW);
            if(rows.isEmpty()) return Optional.<Operation>empty();
            var op=rows.getFirst();
            db.update("""
                    update http_ingestion_operation set status='UNKNOWN',lease_token=?,lease_until=now()+(? * interval '1 millisecond')
                    where operation_id=?
                    """,UUID.randomUUID(),limits.reconciliationLease,op.id());
            return Optional.of(lock(op.id()));
        });
        claimed.ifPresent(op->{
            var result=lookup.find(op.id(),op.workflow(),op.version());
            metrics.lookup("http",result.kind());
            if(result.kind()==CamundaIngestionLookup.Kind.FOUND && result.version()!=null && result.version()>0) {
                accepted(op,result.instanceKey(),op.workflow(),result.version(),null);
            } else {
                int n=db.update("""
                        update http_ingestion_operation set
                        status=case when ? or review_deadline<=now() then 'MANUAL_REVIEW' else 'UNKNOWN' end,
                        next_check_at=case when ? or review_deadline<=now() then null
                          else least(review_deadline,now()+(? * interval '1 millisecond')) end,
                        lease_token=null,lease_until=null,updated_at=now()
                        where operation_id=? and lease_token=? and lease_until>now() and status='UNKNOWN'
                        """,result.kind()==CamundaIngestionLookup.Kind.MULTIPLE,result.kind()==CamundaIngestionLookup.Kind.MULTIPLE,
                        limits.defaultInitial,op.id(),op.token());
                if(n!=1) throw new IllegalStateException("HTTP reconciliation ownership lost");
            }
        });
    }
    private String fingerprint(InboundEnvelope envelope,String correlation,String ttl) {
        try {
            return IngestionIdentity.hash(envelope.payload(),json.writeValueAsString(envelope.attributes()),correlation,ttl);
        } catch(Exception invalid) { throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"Invalid request attributes"); }
    }
    private static void validateKey(String key) {
        if(key==null || key.isBlank() || key.length()>128) throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"Idempotency-Key must contain 1–128 characters");
    }
    private static ResponseStatusException conflict(String message) { return new ResponseStatusException(HttpStatus.CONFLICT,message); }
}
