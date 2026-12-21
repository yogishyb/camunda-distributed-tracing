package com.yogish.camunda.flowgateway.inbound;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.concurrent.TimeUnit;
import org.springframework.stereotype.Component;

/** Low-cardinality, pod-local telemetry. Durable backlog is reported separately. */
@Component
class GatewayMetrics {
    private final MeterRegistry registry;

    GatewayMetrics(MeterRegistry registry) { this.registry = registry; }
    static GatewayMetrics standalone() { return new GatewayMetrics(new SimpleMeterRegistry()); }

    void received() { registry.counter("flow.gateway.ingestion.received", "source", "kafka").increment(); }
    void decision(IngestionLedger.Decision decision) {
        registry.counter("flow.gateway.ingestion.decision", "decision", decision.name().toLowerCase(java.util.Locale.ROOT)).increment();
    }
    void duplicate() { registry.counter("flow.gateway.ingestion.duplicates","source","kafka").increment(); }
    void disposition(IngestionLedger.Status status) {
        if(status==null) return;
        registry.counter("flow.gateway.ingestion.disposition", "status", status.name().toLowerCase(java.util.Locale.ROOT)).increment();
    }
    void dispatch(String source,String outcome,long elapsedNanos) {
        Timer.builder("flow.gateway.dispatch.duration").tag("source",source).tag("outcome",outcome)
                .register(registry).record(elapsedNanos,TimeUnit.NANOSECONDS);
    }
    void lookup(String path,CamundaIngestionLookup.Kind outcome) {
        registry.counter("flow.gateway.reconciliation.lookup", "path",path,
                "outcome",outcome.name().toLowerCase(java.util.Locale.ROOT)).increment();
    }
    void error(String stage) { registry.counter("flow.gateway.operation.errors","stage",stage).increment(); }
}
