package com.yogish.camunda.flowgateway.inbound;

import jakarta.annotation.PreDestroy;
import java.util.concurrent.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** Read-only Camunda reconciliation, with one bounded lookup per lease and no queue of local tasks. */
@Component
class IngestionReconciliation {
    private static final Logger log=LoggerFactory.getLogger(IngestionReconciliation.class);
    private final IngestionLedger ledger;
    private final CamundaIngestionLookup lookup;
    private final ThreadPoolExecutor pool;
    private final int workers;
    private final GatewayMetrics metrics;
    IngestionReconciliation(IngestionLedger ledger,CamundaIngestionLookup lookup,RecoveryLimits limits) {
        this(ledger,lookup,limits,GatewayMetrics.standalone());
    }
    @org.springframework.beans.factory.annotation.Autowired
    IngestionReconciliation(IngestionLedger ledger,CamundaIngestionLookup lookup,RecoveryLimits limits,GatewayMetrics metrics) {
        this.ledger=ledger;this.lookup=lookup;this.workers=limits.workers;this.metrics=metrics;
        this.pool=new ThreadPoolExecutor(workers,workers,0,TimeUnit.MILLISECONDS,new SynchronousQueue<>(),
                Thread.ofPlatform().name("ingestion-reconciliation-",0).factory(),new ThreadPoolExecutor.AbortPolicy());
    }
    @Scheduled(fixedDelayString="${inbound.recovery.poll-interval-ms:1000}")
    void schedule() {
        for(int i=0;i<workers;i++) {
            try { pool.execute(this::runOnce); }
            catch(RejectedExecutionException busy) { break; }
        }
    }
    void runOnce() {
        try {
            ledger.claimDue().ifPresent(c->{
                var result=lookup.find(c.entry());
                metrics.lookup("scheduled",result.kind());
                if(result.kind()==CamundaIngestionLookup.Kind.FOUND) {
                    ledger.accepted(c,result.instanceKey());
                    metrics.disposition(IngestionLedger.Status.ACCEPTED);
                } else if(ledger.unresolved(c,result.kind()==CamundaIngestionLookup.Kind.MULTIPLE,result.detail())) {
                    metrics.disposition(IngestionLedger.Status.MANUAL_REVIEW_REQUIRED);
                    log.warn("Manual ingestion review required: profile={} ingestionId={} reason={}",
                            c.entry().profileId(),c.entry().id(),result.detail());
                }
            });
        } catch(RuntimeException ex) {
            // Lease expiry enables recovery by another worker. No dispatch is attempted by this component.
            metrics.error("reconciliation");
            log.warn("Ingestion reconciliation interrupted ({})",ex.getClass().getSimpleName());
        }
    }
    @PreDestroy void close() { pool.shutdownNow(); }
}
