# Flow Gateway

Independent Spring Boot runtime entry point for Kafka, HTTP and manual profile uploads. Resolves PostgreSQL connection profiles, starts Camunda workflows or publishes correlation messages, and records confirmed instances with distributed tracing. StarterService is preserved.

## Responsibilities

- **Intake and execution:** typed runtime profiles, common inbound envelope and Camunda command adapter; compatible BPMN payload contracts.
- **Kafka lifecycle:** local explicit start/stop and configurable concurrency; no automatic listener restoration.
- **Kafka reliability:** record/topic deduplication, durable ingestion ledger, short transactional claims, failure storage and safe reconciliation.
- **HTTP reliability:** optional durable request keys and lookup-only direct-start reconciliation.
- **Operational metrics:** Actuator/Micrometer/Prometheus counters, latency and backlog.
- **Runtime administration:** legacy profile console plus runtime history, recovery-policy and operator-resolution APIs.
- **Configuration:** FlowConfig supplies Git-backed application properties; business connection profiles remain in PostgreSQL.

## Run locally

1. Start infrastructure and [Flow Config](../FlowConfig/README.md).
2. Create a PostgreSQL database named `flow_gateway`, owned by the configured database user. Flyway manages migrations.
3. Run `./gradlew :FlowGateway:bootRun`.
4. Legacy console: http://localhost:8081/start-service/; Swagger: http://localhost:8081/start-service/swagger-ui/index.html.

The legacy context path is retained for compatibility. Override with `FLOW_GATEWAY_CONTEXT_PATH`. Do not activate overlapping Kafka routes in StarterService and FlowGateway.

## Documentation

- [Module architecture and responsibilities](docs/architecture.md)
- [Ingestion, deduplication and safe retry](docs/delivery-and-idempotency.md)
- [Reconciliation and status lifecycle](docs/reconciliation.md)
- [Recovery configuration, limits, APIs and migration](docs/recovery-operations.md)
- [Design decisions, alternatives and trade-offs](docs/decisions.md)
- [Deferred distributed listener architecture backlog](docs/architecture-backlog.md)
- [HTTP idempotency](docs/http-idempotency.md)
- [Operational metrics](docs/operational-metrics.md)
- [Live Camunda validation checklist](docs/live-camunda-validation.md)

## Verification

`./gradlew :FlowGateway:bootJar :FlowGateway:test`. Failure handling includes simulated Camunda scenarios and embedded PostgreSQL/Kafka tests. Live Camunda end-to-end verification, production alert configuration and security remain follow-up work. The future runtime Gateway console is deferred.

### Validation record (2026-12-21)

- Java 21 compilation of all Gateway main and test sources succeeded using the previously available runtime/test dependency jars.
- JUnit ConsoleLauncher: **73/73 FlowGateway tests passed** (including Spring Boot wiring, all Flyway migrations, embedded Kafka and PostgreSQL, simulated Camunda and HTTP idempotency).
- Shared BPMN contract regression: **20/20 StarterService WorkflowContractTest and PaymentOutputTest cases passed**.
- Console JavaScript syntax and Git whitespace checks passed.
- The Gradle wrapper could not download its distribution; the local Gradle installation encountered a locked dependency cache. Therefore the full Gradle bootJar build, new Prometheus runtime dependency wiring and live Camunda test are not attested by this run. Use the commands above and the live checklist.
