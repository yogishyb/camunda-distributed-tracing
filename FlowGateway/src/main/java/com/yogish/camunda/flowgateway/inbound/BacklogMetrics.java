package com.yogish.camunda.flowgateway.inbound;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.EnumMap;
import java.util.concurrent.atomic.AtomicLong;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** Database counts are cluster-wide snapshots; scrape each pod but aggregate with max, not sum. */
@Component
class BacklogMetrics {
    private final JdbcTemplate db;
    private final EnumMap<IngestionLedger.Status,AtomicLong> counts = new EnumMap<>(IngestionLedger.Status.class);
    private final java.util.Map<String,AtomicLong> httpCounts=new java.util.HashMap<>();
    private final AtomicLong failures = new AtomicLong();
    private final AtomicLong lastSuccess = new AtomicLong();

    BacklogMetrics(JdbcTemplate db, MeterRegistry registry, InboundListeners listeners) {
        this.db = db;
        for (var status: IngestionLedger.Status.values()) {
            var value = new AtomicLong();
            counts.put(status,value);
            Gauge.builder("flow.gateway.ingestion.backlog",value,AtomicLong::doubleValue)
                    .tag("status",status.name().toLowerCase(java.util.Locale.ROOT)).register(registry);
        }
        for(String state: java.util.List.of("DISPATCHING","RETRY_PENDING","UNKNOWN","ACCEPTED","MANUAL_REVIEW")) {
            var value=new AtomicLong();
            httpCounts.put(state,value);
            Gauge.builder("flow.gateway.http.operations",value,AtomicLong::doubleValue)
                    .tag("status",state.toLowerCase(java.util.Locale.ROOT)).register(registry);
        }
        Gauge.builder("flow.gateway.ingestion.failure.history",failures,AtomicLong::doubleValue).register(registry);
        Gauge.builder("flow.gateway.metrics.snapshot.timestamp",lastSuccess,AtomicLong::doubleValue).register(registry);
        Gauge.builder("flow.gateway.kafka.listeners.local",listeners,InboundListeners::localListenerCount).register(registry);
        Gauge.builder("flow.gateway.kafka.consumers.local",listeners,InboundListeners::localConsumerCount).register(registry);
        Gauge.builder("flow.gateway.kafka.consumer.lag.max.local",listeners,InboundListeners::localMaxConsumerLag).register(registry);
    }

    @Scheduled(fixedDelayString="${inbound.metrics.snapshot-interval-ms:30000}")
    void refresh() {
        // One consistent statement; leave the last successful snapshot intact on DB failure.
        var rows=db.query("select status,count(*) as total,count(failure_code) as failures from ingestion_record group by status",
                (rs,i)->new Count(IngestionLedger.Status.valueOf(rs.getString("status")),rs.getLong("total"),rs.getLong("failures")));
        var snapshot=new EnumMap<IngestionLedger.Status,Long>(IngestionLedger.Status.class);
        long failed=0;
        for (var row: rows) { snapshot.put(row.status(),row.total()); failed+=row.failures(); }
        var httpSnapshot=new java.util.HashMap<String,Long>();
        db.query("select status,count(*) as total from http_ingestion_operation group by status",rs->{
            httpSnapshot.put(rs.getString("status"),rs.getLong("total"));
        });
        httpCounts.forEach((status,value)->value.set(httpSnapshot.getOrDefault(status,0L)));
        counts.forEach((status,value)->value.set(snapshot.getOrDefault(status,0L)));
        failures.set(failed);
        lastSuccess.set(java.time.Instant.now().getEpochSecond());
    }
    private record Count(IngestionLedger.Status status,long total,long failures) {}
}
