# Flow Gateway

Runtime entry point for Kafka records, HTTP requests and manual uploads. Resolves active connection profiles, starts Camunda workflows or publishes correlation messages, and records confirmed direct starts with distributed tracing. It runs independently from StarterService.

## Responsibilities

- **Inbound adapters:** Kafka listener lifecycle and record mapping; HTTP start, message and upload endpoints. Profile-based intake normalizes requests into `InboundEnvelope`.
- **Profile management:** temporary legacy console and profile APIs; PostgreSQL owns message definitions, Kafka/HTTP profiles, activation and instance history.
- **Runtime execution:** `RuntimeProfileResolver` resolves typed Kafka/HTTP profiles from PostgreSQL (transport plus ID), and `RuntimeDispatcher` selects direct start, message start or callback through the `WorkflowEngine` port. `BpmnInboundVariables` preserves existing BPMN payload shapes; direct starts select a pinned or latest version and record confirmed instances. Profile-free `/start` and `/start/file` remain explicit manual test APIs.
- **Failure handling:** Kafka failures are persisted in PostgreSQL; retryable records remain uncommitted until accepted by Camunda or explicitly discarded. Invalid records are committed only after durable rejection. HTTP APIs return structured error codes.
- **Configuration:** application properties come from FlowConfig (GitHub). Git config contains infrastructure aliases, not user-created connection profiles.

## Run locally

1. Start the infrastructure and FlowConfig (see [Flow Config](../FlowConfig/README.md)).
2. Create a PostgreSQL database named `flow_gateway`, owned by the configured database user. Flyway creates the tables at startup.
3. Run `./gradlew :FlowGateway:bootRun`.
4. Legacy console: http://localhost:8081/start-service/; Swagger: http://localhost:8081/start-service/swagger-ui/index.html.

The legacy context path is retained for API compatibility; override it with `FLOW_GATEWAY_CONTEXT_PATH`. Do not activate overlapping Kafka routes in StarterService and FlowGateway.

## Kafka recovery

| Record outcome | Database disposition | Kafka offset |
|---|---|---|
| Camunda confirms the start | Confirmed start; pending failure becomes `RECOVERED` | Commit |
| Camunda unavailable, timed out or rejects command | `RETRY_PENDING` | Do not commit; retry at the configured interval |
| Null, invalid UTF-8 or oversized payload | `REJECTED` | Commit after durable DB insert |
| Operator explicitly discards a pending failure | `DISCARDED` with reason | Commit when the record is next delivered |
| Database read/write fails | Cannot confirm disposition | Do not commit |

Flyway creates `kafka_dead_letter`. Each failed record has one row identified by profile, cluster, consumer group, topic, partition and offset; retries update the attempt count and reason. Raw bytes and headers are retained in the database, not exposed by read APIs. The retry interval is `inbound.retry-interval-ms` (default 5000). Kafka redelivery drives retries, not a separate DB worker; an unresolved offset blocks progress in the affected partition.

Runtime APIs (relative to the current context path):

- `GET /api/inbound/profiles/{profileId}/failures?limit=25&before={cursor}` — paginated failure history.
- `GET /api/inbound/profiles/{profileId}/failures/{id}` — failure detail.
- `POST /api/inbound/profiles/{profileId}/failures/{id}/discard` — explicit operator resolution, body `{"reason":"..."}`. This does not cancel a command already in flight or commit Kafka directly. An operator must assess any unknown Camunda outcome before discard.

These endpoints support the future `/flow/gateway` runtime console, not design-time Studio screens. Authentication, authorization, retention and raw-payload protection must be addressed before production exposure.

## Verification

Run `./gradlew :FlowGateway:test`. Kafka listeners reconcile persisted activation and source changes periodically (default 30 seconds). Delivery is still at least once: a replay after a successful Camunda start can create a duplicate instance. Durable idempotency, unknown-outcome reconciliation and live Camunda verification remain follow-up work. Studio and security are out of scope.
