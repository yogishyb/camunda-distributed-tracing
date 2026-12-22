# Flow Gateway architecture

Flow Gateway is an independent Spring Boot runtime application. It receives Kafka records, HTTP requests and manual profile uploads, resolves PostgreSQL connection profiles, builds a typed internal envelope, and dispatches through the Camunda workflow port. StarterService remains separate. Gateway loads service properties from its own Spring Boot YAML and environment overrides, never from user-authored connection profiles. FlowConfig is optional and not a runtime dependency.

## Responsibilities and boundaries

| Area | Implementation | Ownership |
|---|---|---|
| Legacy profile administration | `InboundApi`, `ProfileStore`, `HttpProfiles` | Temporary runtime REST endpoints and static console; future design authoring belongs to Studio/Manager. |
| Runtime source resolution | `RuntimeProfileResolver`, `RuntimeProfile` | Resolve active transport-qualified ID, message binding, source and workflow action. |
| Kafka lifecycle | `InboundListeners`, `Clusters` | Explicit local start/stop, per-profile concurrency and offset commits. No auto-restore; see architecture backlog. |
| Intake normalization | `KafkaMessageAdapter`, `InboundEnvelope`, HTTP controllers | Decode UTF-8, keep source metadata, enforce transport limits. |
| Execution | `RuntimeDispatcher`, `WorkflowEngine`, `CamundaWorkflowEngine` | Direct starts, message starts and callbacks; preserve pinned/latest selector and BPMN-compatible wire shapes. |
| History | `ProfileInstances`, `InstanceHistory` | Confirmed instance associations, Camunda-indexed metadata; publication acknowledgement is not an instance. |
| HTTP idempotency | `HttpIdempotency` | Durable request-key claims and replayed receipts, lookup-only recovery of direct starts. |
| Observability | `GatewayMetrics`, `BacklogMetrics` | Pod-local counters/timers and cluster-wide DB snapshots via Actuator. |
| Reliability | `IngestionIdentity`, `IngestionLedger`, `KafkaIngestionProcessor`, `IngestionReconciliation` | Deduplication, durable dispatch ownership, unknown-outcome handoff and lookup-only reconciliation. |
| Engine client configuration | `GatewayCamundaConfiguration` | Dedicated Gateway Camunda client disables SDK default gRPC retry service policy; addresses and telemetry come from Spring properties. Other applications retain original shared configuration. |
| HTTP errors | `GatewayErrorAdvice`, `FailureCode`, `GatewayException` | Stable safe failure codes and retry/outcome metadata; no raw upstream response body. |
| Recovery administration | `RecoveryPolicyStore`, `RecoveryLimits`, `IngestionRecoveryApi` | Connection-specific policy, platform limits, runtime ingestion history and operator resolution. |

```mermaid
flowchart LR
    K[Kafka] --> L[Listener]
    L --> I[Kafka ingestion processor]
    I <-->|Claim and disposition| DB[(PostgreSQL)]
    H[HTTP and uploads] --> D[Runtime dispatcher]
    I --> D
    D --> E[Camunda adapter]
    E --> C[Camunda]
    DB --> R[Reconciliation worker pool]
    R -->|Indexed lookup only| C
    R --> DB
    A[Runtime recovery APIs] --> DB
    GC[Local YAML / environment variables] --> L
    GC --> R
```

The Kafka normal path does not publish to a second Kafka topic, store every source payload as a database inbox, or depend on a scheduled dispatch worker. PostgreSQL stores a small ingestion identity/state record for each event; failure bytes are persisted only when needed. HTTP paths keep their current semantics and do not use the Kafka ledger; HTTP transport/business idempotency is future work.

## Runtime and design-time separation

Connection profiles and their recovery settings are currently administered in Gateway PostgreSQL, pending Studio's design/deploy separation. The future design-time UI selects identity strategy, ID source, delay bounds and policy. The runtime `/flow/gateway` workspace lists actual active connections, instances, failure reasons and manual review actions. No runtime failure list belongs in the authoring view. No new UI or security gateway is introduced by this implementation.

## Further reading

- [Delivery and deduplication](delivery-and-idempotency.md)
- [Reconciliation, status and operator resolution](reconciliation.md)
- [Configuration and API reference](recovery-operations.md)
- [Architecture decisions and trade-offs](decisions.md)
