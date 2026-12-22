# Design decisions and trade-offs

This is the discussion record for the Gateway refactor. It captures decisions, rationale and rejected alternatives; feature-specific contracts are linked from the README.

| Decision | Reason | Alternative/trade-off |
|---|---|---|
| Independent FlowGateway and FlowConfig; retain StarterService | Incremental replacement without breaking the working baseline | Full rename/migration at once adds risk. No Studio/security work yet. |
| Use local application YAML for now; retain FlowConfig as an optional server | Remove centralized configuration as a startup dependency while retaining the option to reintroduce it | Each service owns its local defaults and environment overrides. |
| Config server is application YAML only (when reintroduced) | User-created connection profiles are business configuration owned by PostgreSQL and ultimately Studio/deployment | Storing Kafka/HTTP connection definitions in Git config confused application properties with design-time business data. |
| Common dispatch and typed runtime profiles | Kafka, HTTP and manual input share engine boundary without rewriting deployed BPMN variables | Separate engine logic per adapter duplicates behavior; exact same wire shape for all sources would break existing workflows. |
| Runtime failures distinct from design-time UI | Operators inspect actual connections, workflow instances and failed records | Design editor should show validation/configuration issues, not production failures. |
| V4 database DLQ | Missing, invalid and retryable source records must not silently drop | Kafka DLQ alone does not provide per-connection structured history; acknowledge only after durable disposition. |
| Two dedup scopes | Replayed offsets and repeated business events are not the same thing | Record key only cannot catch a duplicate at another offset/partition. Topic key needs stable upstream identity; payload hash alone is too aggressive. |
| Separate physical receipt and canonical event | Inspect all deliveries without starting duplicates across partitions | One row per offset cannot arbitrate cross-partition duplicates. One row per event alone loses receipt lineage. |
| Insert + claim in same short transaction | Prevent two pods from dispatching the same event | Keeping DB transaction open through an engine call causes lock contention and still cannot make Camunda atomic. |
| Use Camunda public indexed search | Positive evidence repairs a lost acknowledgement; no dependency on raw Elasticsearch schema | Search eventually consistent; absence not sufficient evidence to resend. |
| Hybrid recovery (normal direct dispatch, durable exception handoff) | A stale DISPATCHING/timeout must not indefinitely block other events on that Kafka partition | Strict Kafka offset policy blocks future records; fully durable inbox copies all payloads and requires a separate normal dispatch layer. Hybrid changes unknown-outcome acknowledgement only. |
| Unknown retry means retry lookup, not start command | Protect against duplicate workflow start after lost acknowledgement | Automatically resend on timeout gives higher availability but allows duplicate effects. Manual review sacrifices automation for safety. |
| Three scheduled workers per pod, leases and skip-locked | Bounded concurrency, multiple replicas and safe takeover; one lookup per lease | One long running job per event ties up workers for minutes. Holding a lock through searches blocks other workers. |
| Profile-specific recovery policy plus platform limits | Business chooses permitted delay/deadline; platform protects availability | Global one-size-fits-all policy lacks flexibility; unconstrained per-profile delays can overwhelm scheduling. |
| Operator confirmed versus operator rejected | Explicit business outcome and auditable reason; do not treat read/acknowledge as resolution | Manual duplicate send or forced acceptance without evidence risks loss/duplication. No resend button yet. |
| Explicit pod-local listener start/stop | Avoid prematurely implementing distributed ownership / split-brain handling | No failover or automatic listener restoration; see the separate [architecture backlog](architecture-backlog.md). |
| Optional HTTP idempotency key | Backwards compatible API with durable duplicate protection and direct-start recovery | Clients without keys and manual test operations retain existing behaviour. Uncertain publication has no reliable indexed receipt lookup. |
| No claim of exactly-once across systems | Kafka, PostgreSQL and Camunda have independent durability and failures | Native engine dedup scopes/TTL do not make ordinary direct starts globally exactly-once; potential future BPMN admission and idempotent external effects. |

## Known limits and follow-up

- Confirmed retryable command rejection and an active dispatch lease can still temporarily block Kafka progress. An unknown handoff permits later events to overtake it; strict ordered business profiles require an explicit design.
- Hash identity uses a configured Kafka cluster alias/topic name and consumer group, not broker topic UUID. Topic recreation and cluster alias changes need a new identity namespace.
- LATEST freezes the selection policy rather than a specific deployed definition key; pinned numeric versions have deterministic selection.
- A duplicate event ID with different bytes is a terminal conflict, not a data update.
- Existing V4 failure history is retained; it has no reliable flowIngestionId for historical ambiguous starts.
- Runtime APIs are unauthenticated local administration today. Raw failure payloads require policy and protection before production.
- Reconciliation alerts currently consist of durable manual-review state and structured warning logs. Operational metrics are implemented; external alert delivery, retention, and live Camunda/worker end-to-end tests remain pending.
