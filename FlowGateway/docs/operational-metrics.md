# Operational metrics

Spring Boot Actuator exposes `/start-service/actuator/metrics` and the Prometheus registry at `/start-service/actuator/prometheus` in the local configuration. Override the context path if necessary. Do not expose Actuator publicly before authorization/network restrictions are in place.

| Micrometer name | Type / interpretation |
|---|---|
| flow.gateway.ingestion.received | Kafka delivery attempts, including broker retries |
| flow.gateway.ingestion.duplicates | Prior receipt/canonical-event dispatch attempts detected, including redeliveries |
| flow.gateway.ingestion.decision | DISPATCH, ACK, WAIT or RECONCILE counter |
| flow.gateway.ingestion.disposition | Recorded outcomes / repeated acknowledged dispositions by status; not a unique event count |
| flow.gateway.dispatch.duration | Timer for direct workflow start, source and accepted/failed outcome; count is the number of start calls, not unique business effects |
| flow.gateway.reconciliation.lookup | Indexed lookup attempts by replay/scheduled/http and found/not_found/multiple/unavailable result |
| flow.gateway.operation.errors | Scheduled Kafka reconciliation errors |
| flow.gateway.ingestion.backlog | Snapshot count of canonical Kafka records by status |
| flow.gateway.ingestion.failure.history | Snapshot count of records that ever recorded failure, including recovered records (not current open DLQ) |
| flow.gateway.http.operations | Snapshot count of keyed HTTP operations by status |
| flow.gateway.kafka.listeners.local | Running local profile containers |
| flow.gateway.kafka.consumers.local | Consumer containers within locally running listeners (includes idle consumers) |
| flow.gateway.kafka.consumer.lag.max.local | Max last-reported lag among local Kafka consumers; NaN/no sample before assignment or collection |
| flow.gateway.metrics.snapshot.timestamp | Unix epoch seconds of last successful DB snapshot (0 before first poll) |

Counters/timers/local gauges belong to the scraping pod. Aggregate counters with sum/rate and lag with max. Persistent DB snapshots represent the same shared database and must be aggregated with max across replicas, not sum. Compare snapshot timestamp to current time; a failed refresh leaves the old snapshot in place. The snapshot query uses grouped counts once per 30 seconds by default (adjust `inbound.metrics.snapshot-interval-ms`); at high volumes consider preaggregation or a separate exporter. No event IDs, profile names, offsets, payloads or business identifiers appear as metric tags.

Suggested monitoring: growth in UNKNOWN_RETRY_SCHEDULED and MANUAL_REVIEW_REQUIRED, RETRY_PENDING age and Kafka lag, lookup unavailability, failure rate/latency, stale snapshots, and no local listener after an intended start. These metrics/logs support an external alerting setup; no alert rules, delivery guarantee or notification platform have been installed.

The Prometheus endpoint needs the Boot-managed `micrometer-registry-prometheus` runtime dependency. Test the endpoint with the normal Gradle build on your machine before configuring your scraper.
