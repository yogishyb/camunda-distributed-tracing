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

For live frontend editing, follow the [standalone Vite instructions](../FlowUI/README.md#run-react-independently). The steps below also cover running the UI directly from Spring Boot.

Flow Config, Flow Studio, Flow Manager and Flow Deploy are not required to create profiles, define messages, activate connections or test ingestion locally. Use the Gateway Connections and Messages screens; new transport profiles will also be authored here until the future design-time migration. Use JDK 21 and run from the repository root:

```bash
docker compose -f Infrastructure/docker-compose.yml up -d
```

On a fresh PostgreSQL volume, Compose initializes `profiles` for StarterService and `flow_gateway` for Gateway. Both use the `profiles` role and its password. If you set `PROFILE_DB_PASSWORD`, use the same value in Compose and the Gateway run configuration. Changing this variable later does not update an existing role's password.

PostgreSQL skips initialization scripts on existing volumes. If your volume predates this setup, run the following once after PostgreSQL is healthy. It keeps existing databases and data intact.

```bash
docker compose -f Infrastructure/docker-compose.yml exec -T profile-db psql -X -v ON_ERROR_STOP=1 -U profiles -d postgres < Infrastructure/postgres/01-flow-gateway.sql
```

Once PostgreSQL is healthy, start the backend and legacy console. Flyway manages the schema inside `flow_gateway`.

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

After installing the frontend dependencies, reload the Gradle project in IntelliJ IDEA. With Gradle handling builds, running `FlowGatewayApplication` directly now includes the UI. You can also double-click **FlowGateway → Tasks → application → bootRunWithFlowUi**. Use `-PwithFlowUi=false` for a backend-only build.

| URL | Purpose |
|---|---|
| http://localhost:8081/flow-gateway/ | Legacy console |
| http://localhost:8081/flow-gateway/ui/ | Shared FlowUI (after installing frontend dependencies) |
| http://localhost:8081/flow-gateway/swagger-ui/index.html | Swagger |
| http://localhost:8081/flow-gateway/actuator/health | Health |

## Create a connection profile

In the shared FlowUI, open **Connections → Create connection profile**, select the protocol/provider, enter the displayed configuration and bind the message definition and workflow (direct starts only). Kafka cluster and topic choices are discovered using existing Gateway APIs. Save creates an inactive profile; activation remains explicit.

The provider catalog and form schema are served by Gateway:

- `GET /api/inbound/connectors` — currently supported runtime providers.
- `GET /api/inbound/connectors/{provider}/schema` — configuration fields, defaults, option discovery, workflow-binding rules and the compatible typed create path.

Kafka and HTTP continue to use their existing create, validation, persistence, recovery and activation APIs. This first increment does not add an IBM MQ/JMS listener or a generic profile database. Unsupported connectors are not advertised. See [connector catalog design](docs/connector-catalog.md).

## Local configuration

The default Spring profile is `local`. Edit [application-local.yml](src/main/resources/application-local.yml) or override the existing environment variables (including `FLOW_GATEWAY_PORT`, `FLOW_GATEWAY_CONTEXT_PATH`, `PROFILE_DB_URL`, `PROFILE_DB_USER`, `PROFILE_DB_PASSWORD`, `CAMUNDA_GRPC_ADDRESS`, `CAMUNDA_REST_ADDRESS`, `PROFILE_KAFKA_BOOTSTRAP` and `OTEL_TRACES_ENDPOINT`). Use environment variables or a secret store for real credentials. FlowConfig and `FLOW_CONFIG_URL` are no longer used by Gateway.

The legacy context path is retained for compatibility. Override with `FLOW_GATEWAY_CONTEXT_PATH`. Do not activate overlapping Kafka routes in StarterService and FlowGateway.

### Kafka Admin link

Open **Tools → Kafka Admin** in the Gateway sidebar. The legacy console uses the same URL. Set `flow.gateway.ui.kafka-admin-url` in [application-local.yml](src/main/resources/application-local.yml) or override it with `FLOW_GATEWAY_KAFKA_ADMIN_URL`. The local default is [Kafbat](http://localhost:8085). Use a browser-accessible HTTP or HTTPS address without credentials. Leave the setting empty to hide the link.

Restart Gateway and reload the page after changing the URL. Both Vite and the packaged frontend read `kafkaAdminUrl` from [the UI configuration endpoint](http://localhost:8081/flow-gateway/ui/config). No frontend rebuild is required for URL changes.

## Documentation

- [Consolidated Flow Platform product roadmap](../docs/flow-platform-roadmap.md)
- [UI redesign plan and delivery checklist](../docs/flow-gateway-ui-plan.md)
- [Module architecture and responsibilities](docs/architecture.md)
- [Ingestion, deduplication and safe retry](docs/delivery-and-idempotency.md)
- [Reconciliation and status lifecycle](docs/reconciliation.md)
- [Recovery configuration, limits, APIs and migration](docs/recovery-operations.md)
- [Design decisions, alternatives and trade-offs](docs/decisions.md)
- [Deferred distributed listener architecture backlog](docs/architecture-backlog.md)
- [Deferred platform security requirements](../docs/flow-platform-security-backlog.md) (required before external/production exposure)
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
