# Deferred architecture backlog — distributed Kafka listener lifecycle

**Decision (2026-12-21): parked.** This backlog is distinct from dispatch reconciliation: the ingestion ledger, idempotency, failure handoff and scheduled Camunda lookup are implemented now. Listener ownership, lifecycle reconciliation and high availability are not part of this release.

## Accepted implementation now

A request to `PUT /api/inbound/profiles/{id}/active` starts or stops a local listener in the receiving pod. The persisted active flag remains the existing profile admission switch, not a desired/actual state controller. The configured concurrency (default 1; range 1–64) creates that number of consumer containers **in that pod**. Kubernetes routing does not broadcast a request. Kafka assigns partitions across actual group members.

- A start on the same pod with identical settings is locally idempotent. A start on another pod can create additional consumers; the group rebalances.
- Stop runs only on the receiving pod. An active profile without a local listener returns HTTP 409 rather than falsely reporting that a remote container was stopped. Use the owning pod directly (e.g. local port-forward). After a crash, an explicit start on a healthy pod is required; a stale active flag alone does not restart consumption.
- Graceful shutdown stops local containers. No ApplicationReady listener restoration and no periodic desired/observed listener reconciler. Changes to listener settings take effect on a subsequent explicit local stop/start.
- The local status shown by the API/console is not a cluster inventory. Independent process starts/restarts and Kubernetes Service routing can yield different status responses.
- This does **not** change Kafka offset durability, ingestion reconciliation, or DB lease fencing for individual events. If an uncommitted dispatch exists when a pod dies, explicit listener restart lets Kafka redeliver and resolve it. Already handed-off events can be reconciled by any healthy Gateway scheduler independently of the listener.

## Alternatives discussed

| Approach | Advantages | Costs / unresolved issues |
|---|---|---|
| Per-pod concurrency | Simple, Kafka balances partitions among actual group members | With 3 partitions and 2 pods, concurrency 1 gives 2 active consumers (one has 2 partitions); concurrency 2 gives 4 consumers, one idle. Multiplies resource overhead with replicas and profiles; lifecycle broadcast still needed. |
| Exact global concurrency | 3 consumers can be split 2+1 among 2 pods; capacity distributed | Need shared membership/health, allocation policy, deterministic assignments, changes on scaling, and safe concurrent start/stop; Kafka does not allocate consumers to application pods. |
| Single-owner connection profile | All consumers for one profile run in one pod; exact profile concurrency; other profiles can be placed on other pods | Hot profile limited by pod CPU/memory. Need capacity-aware assignment, lease renewal, failure detection, failover and safe handoff. |
| Per-profile dedicated workload | Kubernetes schedules a Deployment/StatefulSet per profile; native lifecycle | Many workloads, configuration/version management, operator privileges, startup costs, load balancing and user-driven provisioning; evaluate at scale. |

## Unresolved split-brain issue

For a proposed single-owner lease: if Pod A loses PostgreSQL connectivity but can still talk to Kafka, it may continue consuming after its lease expires; Pod B can acquire the lease and start its listeners. A lease UUID by itself cannot fence a remote Camunda command already sent. Kafka group partition assignment limits normal overlapping partition ownership but does not enforce a single profile owner or exactly-once external side effects. Fencing must be supported at the actual effect boundary.

Investigate fail-closed behavior when renewal is unconfirmed, database-clock deadlines, ownership epochs, strict fencing at durable writes, idempotent downstream side effects, grace periods, lost acknowledgements and rebalancing. Do not introduce these dependencies until we agree the profile ownership model and acceptable availability/fencing trade-offs.

## Future acceptance criteria

- [ ] Define global vs per-pod concurrency semantics, resource budget and partition changes.
- [ ] Decide how profile activation/stop is represented and who owns desired and actual states.
- [ ] Discover healthy replicas and distribute profiles fairly, including high-volume profiles.
- [ ] Restore listeners after process/pod restart, and fail over when an owning pod is gone.
- [ ] Route start/stop to correct owner, handle repeat actions, reconfiguration, rolling deployment, drain and scale.
- [ ] Prevent or safely tolerate split brain in partitioned-network, paused-process and stale-owner scenarios.
- [ ] Verify listener group behavior, failover time, duplicate protection and metrics under concurrent failures.
- [ ] Design strict business-order handling for uncertain events (hybrid handoff permits overtaking).

No item above is a promise of current behavior.
