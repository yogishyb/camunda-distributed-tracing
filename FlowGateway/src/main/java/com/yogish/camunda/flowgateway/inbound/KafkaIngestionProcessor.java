package com.yogish.camunda.flowgateway.inbound;

import com.yogish.camunda.flowgateway.error.FailureCode;
import com.yogish.camunda.flowgateway.error.GatewayException;
import com.yogish.camunda.flowgateway.inbound.KafkaDeadLetterStore.RecordKey;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.stereotype.Component;

/** Returning authorizes acknowledgement; the ledger is the authority for that decision. */
@Component
class KafkaIngestionProcessor {
    private final RuntimeProfileResolver resolver;
    private final KafkaMessageAdapter adapter;
    private final KafkaDeadLetterStore legacy;
    private final IngestionLedger ledger;
    private final CamundaIngestionLookup lookup;
    private final GatewayMetrics metrics;
    KafkaIngestionProcessor(RuntimeProfileResolver resolver,KafkaMessageAdapter adapter,KafkaDeadLetterStore legacy,
                            IngestionLedger ledger,CamundaIngestionLookup lookup) {
        this(resolver,adapter,legacy,ledger,lookup,GatewayMetrics.standalone());
    }
    @org.springframework.beans.factory.annotation.Autowired
    KafkaIngestionProcessor(RuntimeProfileResolver resolver,KafkaMessageAdapter adapter,KafkaDeadLetterStore legacy,
                            IngestionLedger ledger,CamundaIngestionLookup lookup,GatewayMetrics metrics) {
        this.resolver=resolver;this.adapter=adapter;this.legacy=legacy;this.ledger=ledger;this.lookup=lookup;this.metrics=metrics;
    }

    void consume(Profile listenerProfile,RuntimeProfile.KafkaSource source,ConsumerRecord<byte[],byte[]> record) {
        metrics.received();
        String physical=IngestionIdentity.physical(listenerProfile.id(),source,record);
        // Existing V4 terminal dispositions remain authoritative unless V5 has already registered the record.
        boolean legacyPending=false;
        if(!ledger.hasReceipt(physical)) {
            var previous=legacy.state(RecordKey.of(listenerProfile.id(),source,record));
            if(previous.isPresent() && previous.get().terminal()) { metrics.duplicate(); return; }
            legacyPending=previous.isPresent();
        }
        RuntimeProfile route=resolver.resolveKafka(listenerProfile.id());
        if(!source.equals(route.source())) throw new GatewayException(FailureCode.PROFILE_SOURCE_CHANGED);
        var claim=ledger.claim(route,source,record,legacyPending);
        metrics.decision(claim.decision());
        if(claim.duplicate()) metrics.duplicate();
        switch(claim.decision()) {
            case ACK -> { metrics.disposition(claim.entry().status()); return; }
            case WAIT -> throw new RetryPendingException(FailureCode.UNKNOWN_DISPATCH);
            case RECONCILE -> {
                // One bounded lookup. Failure or absence is unresolved, never a new create command.
                var result=lookup.find(claim.entry());
                metrics.lookup("replay",result.kind());
                if(result.kind()==CamundaIngestionLookup.Kind.FOUND) {
                    ledger.accepted(claim,result.instanceKey());
                    metrics.disposition(IngestionLedger.Status.ACCEPTED);
                }
                else if(result.kind()==CamundaIngestionLookup.Kind.MULTIPLE) {
                    ledger.manual(claim,record,new GatewayException(FailureCode.UNKNOWN_DISPATCH));
                    metrics.disposition(IngestionLedger.Status.MANUAL_REVIEW_REQUIRED);
                    org.slf4j.LoggerFactory.getLogger(KafkaIngestionProcessor.class).warn(
                            "Manual ingestion review required: profile={} ingestionId={} reason=multiple instances",
                            claim.entry().profileId(),claim.entry().id());
                } else {
                    ledger.handoff(claim,record,new GatewayException(FailureCode.UNKNOWN_DISPATCH));
                    metrics.disposition(IngestionLedger.Status.UNKNOWN_RETRY_SCHEDULED);
                }
                return;
            }
            case DISPATCH -> { /* first send or definitive prior rejection */ }
        }
        var e=claim.entry();
        // Freeze the configured action/message binding captured in the ledger.
        var snapshot=new RuntimeProfile(e.profileId(),e.profileName(),true,source,
                new RuntimeProfile.MessageBinding(e.message(),e.messageVersion()),
                new RuntimeProfile.DirectStart(e.workflow(),e.version()));
        long key;
        try {
            key=adapter.start(snapshot,record,e.id()).instanceKey();
        } catch(RuntimeException ex) {
            GatewayException failure=ex instanceof GatewayException typed?typed:new GatewayException(FailureCode.INTERNAL_ERROR);
            if(failure.code().outcomeUnknown()) {
                ledger.handoff(claim,record,failure);
                metrics.disposition(IngestionLedger.Status.UNKNOWN_RETRY_SCHEDULED);
                return;
            }
            if(!failure.code().retryable()) {
                ledger.reject(claim,record,failure);
                metrics.disposition(IngestionLedger.Status.SYSTEM_REJECTED);
                return;
            }
            // Confirmed rejection: preserve the existing uncommitted Kafka retry path.
            ledger.retry(claim,record,failure);
            metrics.disposition(IngestionLedger.Status.RETRY_PENDING);
            throw new RetryPendingException(failure.code());
        }
        // Never catch a DB failure and reinterpret it as a failed engine command.
        // Replay will observe DISPATCHING and reconcile rather than create again.
        ledger.accepted(claim,key);
        metrics.disposition(IngestionLedger.Status.ACCEPTED);
    }
    static final class RetryPendingException extends RuntimeException {
        RetryPendingException(FailureCode code) { super(code.name()); }
    }
}
