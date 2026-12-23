# Flow Platform product roadmap

**Baseline:** `625e9f3` on `develop_flowplatform`. This is the consolidated development backlog, not a production-readiness claim. Work incrementally through reviewable pull requests; preserve Gateway legacy functionality and StarterService compatibility until the migration is verified.

## Current foundation

- One context-aware React/TypeScript/MUI/TanStack Query FlowUI, with Gateway and Studio workspaces and independent Vite development.
- Gateway Kafka/HTTP profile creation and activation, message definitions, simulation, per-connection instance and job history, Operate/Jaeger links, searchable ingestion ledger and failure/receipt details.
- Kafka physical/business identity deduplication, durable reconciliation, HTTP keyed request deduplication and direct-start recovery. Recovery-policy editor is implemented.
- Studio BPMN canvas, XML import/export, worker catalog and optional Manager-backed design library.
- Flow Manager PostgreSQL design revisions and release review manifests pinned to revisions. Approval records a review decision only: real Camunda deployment and runtime publication are **not implemented**.
- Mail worker reusable SMTP connection, local authentication cooldown, backoff metadata and local SMTP tests. Worker application payload logs have been reduced.
- Local YAML and environment overrides for every running component; FlowConfig is optional. Distributed Kafka lifecycle and security are deferred. Previous full Gradle/production UI build verification is not current.

## Product priorities (local development)

**Local-first decision:** keep connection/profile and message creation, editing, validation, simulation and activation in Flow Gateway's shared FlowUI workspace. Implement new transport profiles (including JMS/MQ) directly in Gateway first. Gateway must start and perform local authoring/intake using its own database and required infrastructure without Flow Studio, Flow Manager, Flow Deploy or FlowConfig. Design-time authoring migration is deferred until the independent runtime and verified release/publication flow are ready; do not remove existing Gateway authoring APIs or UI.

### Connector catalog and multi-transport ingestion — P0/P1

- [x] Initial Gateway provider catalog and metadata-driven creation form for working Kafka and HTTP connectors; existing typed save/validation APIs preserved.
- [ ] Extract reusable provider-specific creation, validation and listener lifecycle adapters; implement IBM MQ (Jakarta JMS) queues first, then ActiveMQ Artemis. Register providers in the catalog only when their runtime implementation is available.
- [ ] Extend transport-independent ingestion identity, receipt, recovery and reconciliation without losing existing Kafka/HTTP guarantees; document JMS transaction boundaries, broker redelivery and lost acknowledgement tests.
- [ ] Add connectivity testing and edit/clone of inactive profiles; add secure credential references and provider-specific configuration validation before new network connectors are production enabled.
- [ ] Add RabbitMQ, generic AMQP 1.0, Azure Service Bus, SQS and SFTP incrementally, with separate delivery semantics and tests.

### 1. Profile-driven HTTP ingestion — P0

- [ ] Agree a unified payload-only ingestion endpoint selected by an active deployed profile. Keep legacy endpoints compatible during transition; engine-oriented commands/simulation are separate privileged operations.
- [ ] Put workflow version, direct start/message start/callback action, message definition, correlation extraction, TTL, mapping and validation under profile control, not a request caller.
- [ ] Define stable HTTP identity extraction (header / JSON pointer), conflict behavior and a consistent Gateway receipt/status contract. Preserve current idempotency ledger and never turn an uncertain outcome into a blind resend.
- [ ] Distinguish command acceptance, message publication and actual workflow completion; large keys remain strings.
- [ ] Initially retain synchronous dispatch and durable reconciliation; discuss asynchronous durable inbox separately.
- [ ] Add backward-compatibility, validation, duplicate/conflict, uncertain-dispatch and response tests.

### 2. Flow Studio navigation and design-time authoring — BPMN now, profile migration deferred

- [ ] Studio BPMN workflow workspace and worker catalog in the single shared frontend; Messages, Connections, Mappings, Destinations, Releases, Approvals and History are future design-time workspace routes.
- [ ] (Deferred migration) Structured message editor: named/versioned definitions, description, JSON sample and schema validation; persistent revisions through Manager.
- [ ] (Deferred migration) Structured Kafka/HTTP/new transport connection editor: transport fields, message/workflow references pinned to design revisions, concurrency, recovery and HTTP profile rules; validate and preview without starting a listener.
- [ ] (Deferred migration) Mapping editor (JSLT) with input/output preview, validation and safe execution limits. Add destination-profile authoring and reference validation as needed.
- [ ] BPMN/DMN model integration, worker catalog, properties, artifact revision history and immutable cross-artifact references. Design drafts must not mutate runtime.
- [ ] Reuse appropriate existing Gateway UI forms; do not remove Gateway creation routes until feature parity and deployment validation.

### 3. Flow Manager / Flow Deploy — deferred integration after standalone Gateway development

- [ ] Typed artifact validation and dependency manifest checks; reject missing/ambiguous or incompatible references.
- [ ] Environment target registry; release request/review and immutable approved content. Production authenticated review and separation of duties belong to the security gate.
- [ ] Implement durable release execution journal, Camunda deployment with verified receipt and pinned definition identity, idempotent operation handling and explicit uncertain-outcome recovery.
- [ ] Publish only verified released configuration to Gateway runtime store, preserve profile IDs/dedup scope and retain explicit activation; Manager/Studio availability must not be on the hot intake path.
- [ ] Deployment history, version selection, rollback/cutover, failure handling and migration from transitional Gateway configuration. Do not claim release approval equals execution.

### 4. Gateway monitoring and administration — P0/P1

- [ ] **Manual review (P0):** global queue, connection/status/date filters, details, receipts, resolution history, mandatory reason and verified unique Camunda key for confirmation; use existing resolution APIs and preserve no-resend guarantee.
- [x] **Recovery policy editor:** editable inactive-profile timing and identity settings with server limits, save/cancel/reset and identity lock after ingestion. Full runtime verification pending.
- [ ] **HTTP idempotency monitoring (P0):** connection/action/key lookup, safe paginated operation list without raw keys, timestamps, duplicates/conflicts where available, Operate/Jaeger references; distinguish publish receipt from process instance.
- [ ] **Overview (P1):** actual connection counts, local listener/HTTP health, accepted/failed messages, pending retries/manual review, duplicate count, throughput and failure trends, recent activity, time range, refresh preference and filtered metric drill-down. Distinguish pod metrics vs shared DB aggregation.
- [ ] **Global history (P1):** server-side filtering, stable sorting and pagination across connections for instances/ingestion/failures; search by instance key, transport, workflow/status/date; show historical vs currently unresolved failures and retry information.
- [ ] **Settings (P1):** Camunda/Kafka/PostgreSQL connectivity, app version/environment, recovery limits, UI preferences; mask secrets.
- [ ] **Connection lifecycle (P1):** edit inactive connections safely, clone, validate, connectivity test, archive/delete only after dependency checks, configuration history; preserve simulation and legacy console until migration is complete.
- [ ] **HTTP uncertain publication (P1):** manual resolution, operator journal and receipt-reconciliation feasibility; no automatic resending of uncertain publications.

### 5. Mail worker resilience — P0 before dependent flow validation

- [x] Reusable SMTP session, local authentication cooldown and reconnect tests; safe application log changes.
- [ ] Implement worker-admission circuit breaker and transient pre-send failure threshold; avoid consuming retries for jobs deferred without attempting SMTP. See [SMTP circuit breaker design](../MailNotificationWorker/docs/smtp-circuit-breaker.md).
- [ ] Verify pause/drain, one half-open probe, resume and request burst behavior using local SMTP and Zeebe/test doubles; no actual external mail in tests.
- [ ] Correct `SIMULATED` to SMTP acceptance only after shared worker/BPMN contract and regression updates; never claim SMTP acceptance equals delivery.
- [ ] Metrics, circuit/SMTP health and alerting (without recipients/body/credentials); notification duplicate prevention and uncertain-send recovery design.

### 6. End-to-end product validation — P0

- [ ] Kafka and HTTP payment intake; manual simulation; validator, transformer and mail worker; workflow completion and distributed traces.
- [ ] Duplicate handling, Camunda outage, lost acknowledgement, Kafka offset/commit verification, concurrent delivery and SMTP outage/recovery.
- [ ] Live local Camunda and DB integration, Gradle tests and bootJar, `npm ci`, frontend tests, production bundle, packaged Gateway/Studio smoke tests under custom context paths, desktop/mobile regression.
- [ ] Performance/load tests, DB indexes/query review, bounded concurrency and clear observed limitations. Never substitute mocked dashboard data for real API responses.

## Deferred non-functional / production readiness

- [ ] **Security (mandatory before external exposure):** [security requirements](flow-platform-security-backlog.md) — private Gateway, external ingress, identity provider, per-connection access grants, revocation, API-role separation, secret/payload protection and audit.
- [ ] **Alerting/observability:** Prometheus scrape, Grafana dashboards, configurable alerts for failure/review counts, reconciliation backlog, Kafka lag, dispatch/Camunda connectivity and SMTP circuit. Existing metrics are foundation, not complete alerting.
- [ ] **Retention/cleanup:** configurable ledger/payload/HTTP idempotency/receipt retention, scheduled cleanup, DB performance; protect unresolved evidence and guaranteed deduplication horizon. No blind deletion.
- [ ] **Distributed Kafka lifecycle — parked until agreed:** desired vs observed state, automatic restoration, global concurrency, ownership, failover, cluster stop/start, redistribution/scaling, lease fencing, graceful drain, split-brain and strict uncertain delivery ordering. [Separate architecture backlog](../FlowGateway/docs/architecture-backlog.md).
- [ ] **Distributed SMTP circuit scope:** shared per-provider/account health/coordination only after single-process lifecycle is correct; avoid substituting an untested cross-pod lock for delivery guarantees.

Development rule: Java 21/Spring Boot, PostgreSQL additive Flyway migrations, shared React frontend; no FlowConfig runtime dependency. Per-feature tests/docs, small PRs and explicit verification status. Keep production exposure blocked by security/testing gates even when local product features are complete.
