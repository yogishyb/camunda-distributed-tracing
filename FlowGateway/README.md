# Flow Gateway

Independent Spring Boot runtime entry point for Kafka, HTTP and manual profile uploads. Resolves PostgreSQL connection profiles, starts Camunda workflows or publishes correlation messages, and records confirmed instances with distributed tracing. StarterService is preserved.

## Responsibilities

- **Intake and execution:** typed runtime profiles, common inbound envelope and Camunda command adapter; compatible BPMN payload contracts.
- **Kafka reliability:** record/topic deduplication, durable ingestion ledger, short transactional claims, failure storage and safe reconciliation.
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

## Verification

`./gradlew :FlowGateway:bootJar :FlowGateway:test`. Failure handling includes simulated Camunda scenarios and embedded PostgreSQL/Kafka tests. Live Camunda end-to-end verification, production observability and security remain follow-up work. The future runtime Gateway console is deferred.
