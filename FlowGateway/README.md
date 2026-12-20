# Flow Gateway

Runtime entry point for Kafka records, HTTP requests and manual uploads. Resolves active connection profiles, starts Camunda workflows or publishes correlation messages, and records confirmed direct starts with distributed tracing. It runs independently from StarterService.

## Responsibilities

- **Inbound adapters:** Kafka listener lifecycle and record mapping; HTTP start, message and upload endpoints.
- **Profile management:** temporary legacy console and profile APIs; PostgreSQL owns message definitions, Kafka/HTTP profiles, activation and instance history.
- **Workflow execution:** the `WorkflowEngine` port and `CamundaWorkflowEngine` adapter handle direct starts, message starts and callbacks. Direct starts select a pinned or latest version, inject traced workflow variables and record confirmed starts. Existing BPMN variable contracts remain unchanged.
- **Configuration:** application properties come from FlowConfig (GitHub). Git config contains infrastructure aliases, not user-created connection profiles.

## Run locally

1. Start the infrastructure and FlowConfig (see [Flow Config](../FlowConfig/README.md)).
2. Create a PostgreSQL database named `flow_gateway`, owned by the configured database user. Flyway creates the tables at startup.
3. Run `./gradlew :FlowGateway:bootRun`.
4. Legacy console: http://localhost:8081/start-service/; Swagger: http://localhost:8081/start-service/swagger-ui/index.html.

The legacy context path is retained for API compatibility; override it with `FLOW_GATEWAY_CONTEXT_PATH`. Do not activate overlapping Kafka routes in StarterService and FlowGateway.

## Verification

Run `./gradlew :FlowGateway:test`. Kafka listeners reconcile persisted activation state periodically (default 30 seconds). Delivery is still at least once: a replay after a successful Camunda start can create a duplicate instance. Durable idempotency and production failure handling remain follow-up work. Studio and security are out of scope.
