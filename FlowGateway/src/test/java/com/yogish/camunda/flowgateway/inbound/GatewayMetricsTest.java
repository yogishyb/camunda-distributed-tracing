package com.yogish.camunda.flowgateway.inbound;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class GatewayMetricsTest {
    @Test void lowCardinalityCountersAndTimer() {
        var registry=new SimpleMeterRegistry();
        var metrics=new GatewayMetrics(registry);
        metrics.received();metrics.duplicate();
        metrics.decision(IngestionLedger.Decision.RECONCILE);
        metrics.disposition(IngestionLedger.Status.UNKNOWN_RETRY_SCHEDULED);
        metrics.lookup("scheduled",CamundaIngestionLookup.Kind.NOT_FOUND);
        metrics.dispatch("kafka","accepted",5000000);
        assertEquals(1,registry.get("flow.gateway.ingestion.received").counter().count());
        assertEquals(1,registry.get("flow.gateway.ingestion.duplicates").counter().count());
        assertEquals(1,registry.get("flow.gateway.ingestion.decision").tag("decision","reconcile").counter().count());
        assertEquals(1,registry.get("flow.gateway.reconciliation.lookup").tag("outcome","not_found").counter().count());
        assertEquals(1,registry.get("flow.gateway.dispatch.duration").timer().count());
    }
}
