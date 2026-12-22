# Flow Gateway

Independent Spring Boot runtime entry point for Kafka, HTTP and manual profile uploads. Resolves PostgreSQL connection profiles, starts Camunda workflows or publishes correlation messages, and records confirmed instances with distributed tracing. StarterService is preserved.

## Responsibilities

- **Intake and execution:** typed runtime profiles, common inbound envelope and Camunda command adapter; compatible BPMN payload contracts.
- **Kafka lifecycle:** local explicit start/stop and configurable concurrency; no automatic listener restoration.
- **Kafka reliability:** record/topic deduplication, durable ingestion ledger, short transactional claims, failure storage and safe reconciliation.
- **HTTP reliability:** optional durable request keys and lookup-only direct-start reconciliation.
- **Operational metrics:** Actuator/Micrometer/Prometheus counters, latency and backlog.
- **Runtime administration:** legacy profile console plus runtime history, recovery-policy and operator-resolution APIs.
- **Configuration:** Service properties are loaded from local Spring Boot YAML and environment variables; business connection profiles remain in PostgreSQL.

## Run locally

Flow Config is not required. Use JDK 21 and run from the repository root:

```bash
docker compose -f Infrastructure/docker-compose.yml up -d
```

Once PostgreSQL is healthy, create the Gateway database (first run only):

```bash
docker compose -f Infrastructure/docker-compose.yml exec profile-db psql -U profiles -d postgres -c "CREATE DATABASE flow_gateway OWNER profiles;"
```

Flyway manages the schema. Start the backend and legacy console:

```bash
./gradlew :FlowGateway:bootRun
```

To run the shared FlowUI operational console, install Node.js 22.12+ and npm, then run instead:

```bash
cd FlowUI
npm install
cd ..
./gradlew :FlowGateway:bootRun -PwithFlowUi
```

In IntelliJ IDEA, reload the Gradle project after installing the frontend dependencies. In the Gradle tool window, double-click **FlowGateway → Tasks → application → bootRunWithFlowUi**. This task builds the UI and starts Gateway without any extra arguments. The equivalent terminal command is `./gradlew :FlowGateway:bootRunWithFlowUi`.

| URL | Purpose |
|---|---|
| http://localhost:8081/start-service/ | Legacy console |
| http://localhost:8081/start-service/ui/ | Shared FlowUI (requires `-PwithFlowUi`) |
| http://localhost:8081/start-service/swagger-ui/index.html | Swagger |
| http://localhost:8081/start-service/actuator/health | Health |

## Local configuration

The default Spring profile is `local`. Edit [application-local.yml](src/main/resources/application-local.yml) or override the existing environment variables (including `FLOW_GATEWAY_PORT`, `FLOW_GATEWAY_CONTEXT_PATH`, `PROFILE_DB_URL`, `PROFILE_DB_USER`, `PROFILE_DB_PASSWORD`, `CAMUNDA_GRPC_ADDRESS`, `CAMUNDA_REST_ADDRESS`, `PROFILE_KAFKA_BOOTSTRAP` and `OTEL_TRACES_ENDPOINT`). Use environment variables or a secret store for real credentials. FlowConfig and `FLOW_CONFIG_URL` are no longer used by Gateway.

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
