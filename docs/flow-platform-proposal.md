# Flow Platform architecture proposal

**Status** — Proposed design | **First implementation** — Flow Gateway only | **Baseline** — [develop at 71c1300](https://github.com/yogishyb/camunda-distributed-tracing/tree/71c13000748f294379b38f1ac297d91410db7fa1)

This document describes a future design. The [current architecture](architecture.md), [payment walkthrough](payment-initiation.md) and [worker contract](worker-contract.md) describe the running project. The implementation amendment and progress notes below track the runtime changes on the feature branch.

[Platform boundaries](#platform-boundaries) · [Gateway internals](#flow-gateway-internals) · [Deployment](#from-draft-to-running) · [Operations](#runtime-control-and-recovery) · [Flow Studio](#flow-studio) · [Delivery plan](#implementation-and-verification)

## Implementation amendment

**Reliability amendment (supersedes V4 acknowledgement policy below):** Flow Gateway now uses record/topic deduplication with a canonical ingestion ledger and physical receipt lineage. Normal dispatch stays Kafka-to-Camunda; an uncertain outcome is durably handed to PostgreSQL reconciliation before Kafka commits. Reconciliation performs bounded indexed lookups, never blind command resends. Confirmed recoverable rejection still retries from Kafka. For full specifications, statuses, APIs, and decision trade-offs read [Flow Gateway's module documentation](../FlowGateway/README.md#documentation).


Create independent FlowGateway and FlowConfig Gradle modules while preserving StarterService. FlowConfig is retained for future GitHub-backed Spring Boot application properties only; currently every application loads its own local properties. Connection profiles, message definitions and activation state remain in the Gateway PostgreSQL database during the migration. FlowGateway carries forward compatible runtime behavior and the legacy console; internal consolidation is incremental. This supersedes earlier instructions to keep the Gateway implementation inside StarterService. New UI, management and security services are deferred.

**Security workstream:** See the [deferred platform security backlog](flow-platform-security-backlog.md). Flow Gateway remains private; client application authentication and per-connection authorization are mandatory before external exposure, but are parked while local product functionality is completed.

## The decision

A developer changes a Kafka topic on a draft connection profile. Saving the draft must leave today's consumer, routing and running instances alone. Only a successful deployment should make the revised configuration eligible for activation.

The first engineering task is to extract the runtime capabilities of StarterService into an independently deployable **Flow Gateway** module. StarterService remains unchanged. Separate the Gateway execution logic from its temporary legacy profile management screens and APIs.

| Implement in the first phase | Design now and build later |
|---|---|
| Common execution path for Kafka, HTTP and manual uploads | Dedicated React application and custom BPMN designer |
| Runtime profile reader and typed workflow bindings | Authoring backend, draft storage and approval workflow |
| Listener lifecycle, recovery and runtime status | Versioned release packages and promotion between environments |
| Camunda command adapter, tracing and history | Separate management deployment, additional transport adapters |
| Compatibility tests for existing callers and deployed models | Physical module renames and changes to public URLs |

**Transition rule.** The current console can still save inactive profiles and explicitly activate them. Treat these as runtime administration operations during phase one. They do not yet provide immutable drafts, deployment approvals or rollback. Do not advertise design-time isolation until the release boundary exists.

## Platform boundaries

```mermaid
flowchart TD
    Studio[Flow Studio] --> Manager[Flow Manager API]
    subgraph Management[Flow Manager]
        Manager --> Designer[Flow Designer]
        Manager --> Deploy[Flow Deploy]
        Manager --> Control[Flow Control]
        Designer --> Drafts[(Design revisions)]
        Drafts --> Deploy
        Deploy --> Releases[(Release journal)]
    end
    Deploy -->|Deploy BPMN and DMN| Zeebe[Camunda Zeebe]
    Deploy -->|Promote verified release| Runtime[(Runtime configuration)]
    Control -->|Set desired state| Runtime
    Runtime -->|Read active revision| Gateway[Flow Gateway]
    Sources[Kafka and HTTP] --> Gateway
    Gateway -->|Start or publish| Zeebe
    Zeebe <-->|Activate and complete jobs| Workers[Flow Workers]
    Gateway -->|Report observed state| Status[(Runtime status)]
    Status --> Control
```

Flow Designer, Flow Deploy and Flow Control are logical modules within Flow Manager. Begin with one management backend when that phase starts. Extract a module only when a separate owner, scaling need or release cycle justifies it.

| Module | Owns | Boundary |
|---|---|---|
| **Flow Studio** | Browser navigation, editors, previews, validation feedback, deployment and operations screens | Calls authenticated APIs. Holds no broker, database or Zeebe credentials. |
| **Flow Manager** | Management API, authorization, environment selection, audit and coordination between management modules | Leaves per-message execution to Gateway. |
| **Flow Designer** | Editable profiles, workflow models, DMN resources, message definitions, JSLT mappings, destination profiles and revision history | Saves drafts and validates design references. Cannot start listeners. |
| **Flow Deploy** | Immutable manifests, dependency checks, approvals, release execution, engine bindings and rollback records | Publishes verified runtime configuration. Does not consume messages. |
| **Flow Control** | Desired state, pause, resume, drain requests and fleet status | Changes operational intent independently of artifact versions. |
| **Flow Gateway** | Resolve deployed routes, manage listeners, normalize messages, submit commands and record confirmed starts | Reads deployed configuration. Does not edit drafts or approve releases. |
| **Flow Workers** | Validation, transformation, notification and other business tasks | Receive Zeebe jobs. Remain independent of source transports. |
| **Flow SDK** | Shared worker lifecycle, message contracts, trace propagation and failure handling | Proposed evolution of `common-library`. Keep business rules and application repositories out of it. |

Camunda remains the execution engine. Operate provides instance inspection, Tasklist handles human tasks, and Jaeger shows instrumented operations. Studio links to these tools. PostgreSQL stores platform configuration and associations. It does not replace Zeebe's execution state.

## Physical modules, UI hosting and API ownership

The target deployment topology is below. These are future boundaries, not a requirement to rename Gradle modules or introduce new services in phase one.

| Component | Physical form | UI | API ownership |
|---|---|---|---|
| `flow-studio` | Independent React/TypeScript application served by Nginx | All custom platform screens, including runtime operations | Consumes authenticated APIs; no business API |
| `flow-manager` | Spring Boot application | None | Management REST APIs |
| Flow Designer, Flow Deploy, Flow Control | Logical packages inside Flow Manager | None | Management endpoints exposed by Flow Manager |
| `flow-gateway` | Spring Boot runtime application (initially StarterService) | No dedicated UI in target architecture | Runtime intake HTTP APIs and transport adapters |
| `flow-workers` | Independently deployable worker applications | None | Zeebe job handlers; no business HTTP API required |
| `flow-sdk` | Shared Java library (evolution of common-library) | None | Java contracts, not network endpoints |
| `infrastructure` | Deployment and infrastructure configuration | None | None |

Studio is deployed independently from Manager and Gateway. Nginx serves compiled frontend assets and SPA routes. Configure authenticated API routing without exposing database, broker or engine credentials to the browser. Operate, Tasklist, Jaeger and Kafbat retain their own UIs.

### Proposed repository structure

```text
flow-platform/
  flow-studio/
    src/
      dashboard/
      designer/
      connections/
      deployments/
      runtime/
      monitoring/
      administration/
  flow-manager/
    api/
    designer/
    deploy/
    control/
    security/
    audit/
  flow-gateway/
    profile/
    intake/
    runtime/
    workflow/
    history/
    observability/
    bootstrap/
  flow-workers/
    data-validator/
    data-transformer/
    notification-worker/
  flow-sdk/
    contracts/
    tracing/
    worker/
    exceptions/
  infrastructure/
    docker/
    kubernetes/
    database/
```

The tree is illustrative: retain existing worker modules and names until migration is justified. Manager feature packages are not separate deployables. Studio feature packages are not separate frontend applications.

### Management and runtime API boundaries

The following management URL families are proposed, not existing routes.

| API family | Owner inside Flow Manager |
|---|---|
| `/api/design/**` | Flow Designer |
| `/api/profiles/**` | Flow Designer |
| `/api/mappings/**` | Flow Designer |
| `/api/deployments/**` | Flow Deploy |
| `/api/approvals/**` | Flow Deploy |
| `/api/runtime/**` | Flow Control |
| `/api/monitoring/**` | Flow Control, coordinating read-only history and engine queries |
| `/api/admin/**` | Flow Manager |

Gateway owns actual message intake, JSON and multipart uploads, direct workflow starts, message starts and callbacks. It also owns runtime ingestion failure records and their read/resolution APIs. A future `/flow/gateway` workspace will list runtime connections and their per-connection failure details; design-time connection editors do not display live failures. Kafka and future JMS/SFTP adapters are runtime entry points, not management REST APIs. Preserve existing public URLs during phase one, including the profile-free test paths. Health and metrics endpoints are operational endpoints, not business APIs.

Studio's runtime workspace calls Manager for desired state, observed state, pause, resume, drain and retry. Manager authorizes and audits changes; Control writes desired state to the runtime store; Gateway reconciles and reports observed state. A pause request is not proof that the listener has stopped. Manager does not process individual inbound messages.

For Studio's real Send payload action, the choice between a directly authenticated Gateway endpoint and a Manager proxy remains open. In either case Gateway owns dispatch, and the action must be authorized, audited and visibly distinct from a side-effect-free preview.

### Internal communication and runtime independence

Designer writes drafts; Deploy verifies and promotes immutable runtime snapshots and deploys engine resources; Control updates desired state. Gateway reads promoted snapshots and desired state, writes observations and confirmed instance associations, and dispatches to Zeebe. Workers receive jobs from Zeebe and execute business logic. Manager reads runtime status and history through authorized read contracts; it does not require a synchronous call on every message. Gateway must not depend on Studio or Manager availability for each intake attempt, subject to runtime store availability and the configured stale-state policy.

### Gateway API versus non-API packages

| Package | Classification |
|---|---|
| `intake.adapter` | Inbound HTTP API and non-HTTP transport entry points |
| `management` | Transitional console and management APIs; migrate to Manager later |
| `profile.domain`, `profile.application` | Internal domain and application logic |
| `intake.application` | Internal intake use case |
| `runtime` | Internal lifecycle and reconciliation |
| `workflow`, `workflow.adapter.camunda` | Internal dispatch and outbound engine integration |
| `history` | Internal recording and querying |
| `observability` | Internal instrumentation |
| `bootstrap` | Internal wiring and configuration |

Non-API means no direct business HTTP endpoint; outbound adapters and internal Java contracts may still communicate with other systems.

### Migration boundary

Phase one retains the existing StarterService Gradle module, static console and compatible endpoints. Refactor execution behind the package boundaries above without introducing Studio, Manager or physical module renames. Later migrate management APIs and UI to Manager and Studio, and remove the transitional Gateway console only after feature parity and verified release isolation.

## Flow Gateway internals

### Legacy code and proposed ownership

| Current implementation | Proposed responsibility |
|---|---|
| [InstanceController](../StarterService/src/main/java/com/yogish/camunda/starterservice/controller/InstanceController.java) | Parse requests and translate results to HTTP responses. Delegate route selection and dispatch. |
| [InboundApi](../StarterService/src/main/java/com/yogish/camunda/starterservice/inbound/InboundApi.java) | Separate management endpoints from the manual upload adapter. Keep URLs stable. |
| [InboundListeners](../StarterService/src/main/java/com/yogish/camunda/starterservice/inbound/InboundListeners.java) | Split listener lifecycle from record conversion and delivery acknowledgement. |
| [KafkaWorkflowStarter](../StarterService/src/main/java/com/yogish/camunda/starterservice/inbound/KafkaWorkflowStarter.java) | Move metadata extraction to the Kafka adapter. Share envelope construction and process starts with HTTP. |
| [CamundaInstanceService](../StarterService/src/main/java/com/yogish/camunda/starterservice/service/impl/CamundaInstanceService.java) | Implement the workflow command port. Centralize version selection, start and publish commands. |
| [ProfileStore](../StarterService/src/main/java/com/yogish/camunda/starterservice/inbound/ProfileStore.java) and [HttpProfiles](../StarterService/src/main/java/com/yogish/camunda/starterservice/inbound/HttpProfiles.java) | Adapt both existing tables to one runtime view. No table consolidation required in phase one. |
| [ProfileInstances](../StarterService/src/main/java/com/yogish/camunda/starterservice/inbound/ProfileInstances.java) and [InstanceHistory](../StarterService/src/main/java/com/yogish/camunda/starterservice/inbound/InstanceHistory.java) | Separate recording from querying. Batch-fetch engine state for known keys and preserve message-start history. |

### Package plan

Keep one independent FlowGateway Gradle module initially. Within it, group by responsibility first, then by adapter where necessary. Package names below are proposed target boundaries; the current implementation moves toward them incrementally.

| Package | Types and responsibilities |
|---|---|
| `profile.domain` | `ProfileRef`, `RuntimeProfile`, `MessageBinding`, typed source configurations and workflow actions |
| `profile.application` | `ResolveActiveProfile` and configuration validation |
| `intake.application` | `ReceiveMessage`, `InboundCommand`, `EnvelopeFactory` and transport-independent checks |
| `intake.adapter` | Kafka record, HTTP JSON, multipart upload and manual test adapters |
| `runtime` | `ConnectionRuntime`, registry, lifecycle coordinator, reconciliation and instance status |
| `workflow` | `WorkflowDispatcher`, `WorkflowEngine` port, typed commands and outcomes |
| `workflow.adapter.camunda` | Camunda client calls, variable mapping, timeouts and error translation |
| `history` | `InstanceRecorder`, `InstanceQuery`, PostgreSQL associations and Camunda metadata queries |
| `observability` | Trace decorators, counters, timings and exception reporting |
| `management` | Existing console and configuration APIs during migration. Later moves to Flow Manager. |
| `bootstrap` | Spring wiring, adapter registration and configuration properties |

Dependencies point toward application contracts. No Kafka record, multipart request, JDBC row or Camunda response type should appear in the core command. Keep small local helpers local. Introduce an interface for a real boundary or alternate implementation, without creating an interface per class.

### One execution path

```mermaid
flowchart TD
    K[Kafka record] --> A[Build inbound command]
    H[HTTP request] --> A
    U[Profile upload] --> A
    A --> R[Resolve active profile]
    R --> V[Validate input and binding]
    V --> E[Build named envelope]
    E --> D{Workflow action}
    D -->|Direct start| S[Create instance]
    D -->|Message start| P[Publish start message]
    D -->|Callback| C[Publish correlated message]
    S --> I[Record instance key]
    P --> M[Return publication key]
    C --> M
    I --> T[Return transport outcome]
    M --> T
```

1. **Adapt.** Decode raw input once. Keep the original payload, message ID, transport metadata and trace carrier. Enforce transport-specific limits at the boundary. Never put a Kafka offset or multipart object in the business payload.
2. **Resolve.** Use a composite profile identity, such as `(KAFKA, 7)`. Kafka and HTTP currently have independent ID sequences. Resolve the selected profile's current allowed action. Reject disabled or mismatched routes before sending anything.
3. **Validate.** Check size, required identities, action-specific fields and correlation data. Leave business schema selection and JSON validation to the existing validator worker.
4. **Normalize.** Build the shared message structure once. A console upload retains the selected profile identity with a manual source marker. It never fabricates broker metadata or advances offsets.
5. **Dispatch.** Use one typed action. The Camunda adapter creates or publishes exactly one command per attempt. It translates client-specific exceptions before returning control to the transport.
6. **Observe.** Tag the operation with its origin. Record an instance association only after a confirmed direct start. Preserve a publication acknowledgement as a distinct outcome.
7. **Acknowledge.** HTTP returns the appropriate key as a string. Kafka allows its offset to advance only after acceptance or an explicitly configured terminal disposition.

Profile-free `/start` and `/start/file` are deliberate test paths. They supply an explicit workflow and use the reserved `@manual` slot. Preserve this behavior through a separate test-target resolver that reuses the same envelope and dispatch logic. It must never masquerade as a deployed profile.

### Contracts and ownership

| Contract | Minimal data or operation | Design constraint |
|---|---|---|
| `ProfileRef` | Transport and profile ID | Unambiguous across profile stores |
| `RuntimeProfile` | Identity, message binding, workflow action, desired state and effective configuration | Immutable snapshot for one attempt |
| `InboundCommand` | Origin, message ID, raw payload, headers, source metadata and trace carrier | Preserve numeric and string types according to the input contract |
| `DirectStart` | Process ID and optional version today, pinned deployment identity later | Does not accept callback parameters |
| `MessageStart` | Subscription name, message ID, correlation key and time to live | Acknowledgement may precede creation |
| `Callback` | Subscription, business correlation key, message ID and time to live | Does not replace the instance's original trace context |
| `WorkflowOutcome` | `Started(instanceKey, definitionVersion)` or `Published(messageKey)` | Never substitute a publication key for an instance key |

Use Java records for values and a sealed hierarchy for the distinct workflow actions. Keep transport extension open through adapter registration. A future JMS adapter should translate messages and handle acknowledgements without changing the Camunda adapter or the business workers.

### Preserve the existing payment contract

An illustrative, abbreviated start request from the gateway to Zeebe follows. The wire payload remains a string. The profile defines the map key.

```json
{
  "workflowContext": {
    "inboundProfile": {"transport": "KAFKA", "id": 7, "name": "PAYMENT_IN"},
    "traceContext": {
      "traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
    }
  },
  "connectionProfileInboundMessage": {
    "PAYMENT_INITIATION_REQUEST_MSG": {
      "messageId": "7:payments:0:42",
      "connectionProfileName": "PAYMENT_IN",
      "messageVersion": 1,
      "sourceType": "KAFKA",
      "payload": "{\"paymentId\":\"PAY-000001\"}",
      "headers": {},
      "sourceMetadata": {"cluster": "local", "topic": "payments", "partition": 0, "offset": 42}
    }
  }
}
```

Use the [full payment sample](payment-initiation.md#3-send-one-payment) for validation. The abbreviated example omits mandatory business fields.

- Start events map `connectionProfileInboundMessage` into `MESSAGES_DATA`. Callback mappings must preserve earlier message slots.
- `workflowContext` carries trace context and origin. Keep the exact capitalization of the four process roots, including `workerOutputData` and `decisions`.
- Workers return `workerResult.<workerOutputKeyName>`. The BPMN output mapping selects its destination. In the [reference workflow](../examples/payment-initiatioon-flow/PAYMENT_INITIATION_PROCCESSOR_WORKFLOW.bpmn), `workerResult.notification` becomes `workerOutputData.notificationResult`.
- The Gateway has no authority to merge worker outputs or rewrite JSLT. Preserve the existing payment model, log statements, fixtures and worker behavior.

## From draft to running

This section defines the future management contract that the Gateway should be able to consume. It does not require implementing Flow Manager in the initial refactor.

```mermaid
sequenceDiagram
    participant Dev as Designer
    participant M as Flow Manager
    participant Z as Zeebe
    participant DB as Runtime store
    participant G as Flow Gateway
    Dev->>M: Save revision 2 as draft
    Note over DB,G: Revision 1 continues processing
    Dev->>M: Submit pinned release for approval
    M->>M: Check approval and dependencies
    M->>Z: Deploy approved resources
    Z-->>M: Return definition keys and versions
    M->>DB: Commit release and desired state
    G->>DB: Read promoted revision
    G->>G: Drain old listener and start replacement
    G-->>DB: Report applied revision and health
```

### Example release

A designer changes `PAYMENT_IN` from topic `payments.v1` to `payments.v2`. The profile revision and Camunda process version can differ. An unchanged BPMN can retain its deployed definition while the connection revision advances.

| Event | Designer sees | Gateway serves |
|---|---|---|
| Save draft | Revision 2, editable | Revision 1 on `payments.v1` |
| Submit and approve | Immutable release candidate, pinned dependencies | Revision 1 |
| Deployment fails before promotion | Failed release and error details | Revision 1 |
| Promote successfully | Desired revision 2 | Revision 1 drains, then revision 2 starts |
| Listener cannot start | Desired 2, observed failed | Explicit failure and retry. No silent success. |
| Roll back | New audit entry selecting revision 1 | Reconcile to the previous binding |

A topic or consumer group change requires an explicit offset policy. Kafka offsets belong to a group, topic and partition. Switching topics does not transfer progress. Rollback also does not undo already submitted workflows, emails or consumed records.

### Release procedure

1. Freeze exact revisions for process, DMN, message definition, profile, mapping and any destination. Store the environment, manifest hash, approval identity and release ID.
2. Validate model syntax, action compatibility, registered job types, schema references, cluster aliases and secrets. Require non-production testing before promotion.
3. Deploy changed engine resources and record returned keys with the release. A design revision is not a Camunda definition version.
4. In one PostgreSQL transaction, publish the verified runtime snapshot, move its active pointer and set the initial desired state. Default a newly deployed, enabled profile to `RUNNING`. Preserve an operator's explicit pause across upgrades unless the release explicitly requests a resume.
5. Notify the Gateway after commit. Periodic reconciliation recovers a missed notification. Mark the deployment operational only when the expected revision is observed.
6. Record each completed step. An uncertain Zeebe response requires checking deployment evidence before retrying. PostgreSQL and Zeebe do not share a transaction.

**Important routing constraint.** A new Camunda deployment can change the behavior of callers that use latest-version selection, message subscriptions or an independently resolved DMN. Pin direct starts to the approved definition where supported. Isolate version-sensitive subscriptions and decision bindings before promising atomic cutover. Keep old definitions available to in-flight instances.

### Storage boundaries

Use one PostgreSQL instance at first. Separate ownership through schemas and database permissions when management services are introduced.

| Proposed schema | Owner | Data |
|---|---|---|
| `design` | Flow Designer | Drafts, artifact revisions, model content, dependencies and version history |
| `deployment` | Flow Deploy | Release manifests, approvals, hashes, deployment attempts and returned engine identities |
| `runtime` | Flow Deploy, Flow Control and Flow Gateway with separate table permissions | Immutable snapshots, active references, desired state, observed state, lease information and instance associations |
| `audit` | Append-only management events | Actor, environment, action, time, before and after revision references and outcome |

The Gateway reads released snapshots, writes its own runtime observations and records instance associations. It must not require design schema access. Store credential references, never passwords, in configuration snapshots.

Existing [Flyway migrations](../StarterService/src/main/resources/db/migration) stay intact. Initially adapt the current tables through repositories. Future migrations should be additive, preserve transport-qualified IDs, backfill immutable releases, compare resolved routes before cutover and retain the previous read path until verification. Avoid renumbering applied migrations.

## Runtime control and recovery

### Desired state and observed state

Operators set **desired state**. Each Gateway reports **observed state** with its application instance ID, applied revision, heartbeat, last transition and sanitized error. An enabled listener may still be waiting for a partition.

```mermaid
flowchart TD
    Wake[Startup, notification or periodic scan] --> Read[Read active revision and desired state]
    Read --> Want{Should receive traffic?}
    Want -->|No| Drain[Stop intake and drain in-flight work]
    Want -->|Yes| Compare{Healthy at desired revision?}
    Compare -->|Yes| Report[Report observed state]
    Compare -->|No| Start[Create or replace runtime]
    Start --> Ready{Ready?}
    Ready -->|Yes| Report
    Ready -->|No| Retry[Record failure and back off]
    Retry --> Wake
    Drain --> Report
```

Serialize changes per profile on each pod. Re-read the desired revision before applying a delayed retry. Cancel obsolete retries when a profile is stopped. A repeated activation request must not register another listener. The HTTP adapter checks eligibility at request time and needs no Kafka container.

| Operator action | New work | Existing work |
|---|---|---|
| Start profile | Allow new deliveries once ready | Existing instances continue |
| Pause profile | Reject new HTTP requests or stop polling | Finish accepted work subject to a drain deadline |
| Block new workflow starts | Deny direct and message starts through Gateway | Keep required callback routes enabled |
| Resume | Restore eligible routes | Continue from committed offsets |
| Cancel instance | Separate, explicitly authorized engine action | Targets only the selected instance |
| Retire release | Remove eligibility for new routing after dependency checks | Retain resources still required by active instances |

A Gateway-level start block only governs traffic passing through that Gateway. Direct Zeebe clients and engine timers need their own controls.

### Scaling and failure handling

- **Kafka.** Use the same configured group for replicas of one profile. With six partitions and three pods running two consumers each, at most six consumers can own partitions. Extra consumers can be healthy but idle. Use separate groups when two profiles must each receive every record.
- **HTTP.** Scale stateless handlers behind a load balancer. Authorize profile access server-side. Keep transport identity distinct from business attributes and Camunda tenant identity.
- **Configuration.** Start with database reads to preserve current behavior. Introduce a bounded revision-aware cache only after measurement. Define a maximum acceptable stale period and fail closed for unknown or expired activation state.
- **Backpressure.** Bound in-flight commands and request timeouts. Keep Kafka acknowledgement tied to the outcome. If introducing concurrency, preserve partition ordering and never commit past an unfinished record.
- **Future file polling.** SFTP needs exclusive ownership through leases or atomic claiming. Kafka group semantics cannot coordinate file pollers.

| Failure | Expected handling |
|---|---|
| Invalid profile or missing binding | Reject before dispatch. Surface an actionable configuration error. |
| Invalid payload | Reject HTTP with a client error. Kafka null, invalid UTF-8 and oversized payloads are stored as terminal `REJECTED` failures before advancing the offset. |
| Temporary engine outage | Definitive rejection stays `RETRY_PENDING` with Kafka redelivery; an uncertain transport failure enters `UNKNOWN_RETRY_SCHEDULED` after durable handoff, then the Kafka offset may commit. |
| Timeout after submission | Persist the unknown outcome, raw record and reconciliation schedule atomically, then commit. Repeated indexed lookups may verify an instance; deadline or multiple matches require manual review, never automatic resend. |
| Start accepted, history write fails | Record a recoverable error with profile and instance keys. Do not restart the workflow solely to reconstruct history. |
| Crash after Zeebe acceptance but before offset commit | Expect redelivery. Use stable source IDs, deduplication and idempotent business actions. |
| Gateway shutdown | Stop intake, drain bounded in-flight work, commit confirmed outcomes and close resources. |

**Kafka failure queue (V4 historical policy, superseded by the implementation amendment).** Flyway V4 creates `kafka_dead_letter`, keyed by the profile, cluster alias, consumer group, topic, partition and offset. The row retains the source bytes, headers, classified failure, attempt count and disposition. Kafka itself is the retry mechanism. There is no separate database replay worker. A failed DB read or write prevents acknowledgement. Successfully retried records are marked `RECOVERED`; explicit operator discard marks `DISCARDED` and allows the offset to advance on redelivery. Discard cannot cancel a command already in flight. Operator APIs currently reside in Flow Gateway; authenticated access, payload retention/protection and the separate runtime UI will be implemented later. The failure list/detail API excludes raw payload, key and headers.

**Delivery guarantee.** The starting point is at-least-once Kafka processing. A local deduplication table alone cannot guarantee exactly-once effects across PostgreSQL, Zeebe and external systems. Define replay and reconciliation behavior before enabling non-idempotent actions at scale.

### Observability

Continue using the existing OpenTelemetry context carrier. Wrap the shared use case with tracing and timing decorators. Keep spans for transport receipt and Camunda commands. Record `inbound.profile` and `camunda.process.instance.key` together after direct creation. Preserve large keys as strings in API responses.

Keep the existing Jaeger service name `starter-service` until tracing configuration, dashboards and links can move together. Retain the links to Operate and the two levels of Jaeger search. Publication-only routes must not invent an instance key.

Measure intake rate, rejection count, dispatch latency, consumer lag, history-write failures and desired versus observed revision mismatches. Use bounded labels such as action, transport and outcome. Keep instance keys and message IDs in traces or structured diagnostics.

## Flow Studio

Flow Studio is a future dedicated React and TypeScript application. Until it reaches feature parity, the existing [console](../StarterService/src/main/resources/static) remains available. The Gateway refactor does not rewrite the UI.

| Workspace | Developer or operator task |
|---|---|
| Dashboard | Select environment and inspect recent releases, failed listeners and drift |
| Design | Edit BPMN and DMN, define messages and test versioned JSLT mappings with synthetic data |
| Connections | Author inbound and destination profiles, choose cluster aliases and bind workflow actions |
| Deployments | Compare revisions, inspect dependencies, request approval, promote and roll back |
| Runtime | Future `/flow/gateway`: inspect runtime connections and their failures/reasons; inspect desired and observed state, drain, pause, resume and retry eligible connections |
| Monitoring | Browse instances and open Operate or Jaeger with relevant filters |
| Administration | Manage environment access, component registry and secret references |

**Proposed stack.** Vite, React Router and Ant Design for the application shell. TanStack Query for server data, React Hook Form for dynamic profile forms, and Zustand only for shared editor state. Embed `bpmn-js` and `dmn-js` for modeling and Monaco for JSON, FEEL and JSLT editing. Provide server-side validation and preview using the same runtime libraries.

Studio should label environment, artifact version, deployed revision and approval state prominently. **Save draft**, **Deploy**, **Activate** and **Send payload** are separate actions. Preview uses sample data with no side effects. Sending a payload starts real work and can trigger email. Broker administration remains in Kafbat.

## Implementation and verification

### Flow Gateway only

**Current implementation on `feature/flow-gateway-config`:** independent application namespace; Kafka and HTTP adapters, profile uploads and Camunda command adapter; explicit pod-local start/stop with configurable consumer concurrency (distributed restoration deferred). `RuntimeProfile` identifies profiles by transport and ID, models source settings, message bindings and direct / message-start / callback actions, and is resolved from existing PostgreSQL stores by `RuntimeProfileResolver`. All profile-based intake uses `InboundEnvelope` and `RuntimeDispatcher`. The dispatcher selects the configured pinned/latest version or message action; `BpmnInboundVariables` translates the common internal envelope into the existing HTTP or Kafka/manual BPMN wire shape. Profile-free manual test endpoints retain their explicit workflow and `@manual` contract through the existing engine port. History resolves the same transport-qualified identity, including inactive profiles. The original runtime consolidation preserved existing schemas and routes; Flyway V4 now adds the Kafka failure queue and runtime failure APIs. At that historical change set application properties were separate in FlowConfig; Gateway now loads its own local application YAML. Source changes require explicit local stop/start; stale-source records are not dispatched under a new profile binding. V5 adds durable record/topic idempotency, exceptional handoff, leased reconciliation and operator resolution. V6 adds local listener concurrency; V7 adds optional HTTP request idempotency. Operational metrics are available; exactly-once business side effects, production alerting/security and live end-to-end verification remain open. See the [deferred architecture backlog](../FlowGateway/docs/architecture-backlog.md). The table below remains the future target change-set sequence, not a claim that every exit criterion has been met.

```mermaid
flowchart LR
    K[Kafka listener] --> A[Inbound envelope]
    H[HTTP intake] --> A
    U[Profile upload] --> A
    DB[(PostgreSQL profiles)] --> R[Runtime profile resolver]
    A --> D[Runtime dispatcher]
    R --> D
    D --> M[BPMN compatibility mapping]
    M --> W[WorkflowEngine]
    W --> C[Camunda adapter]
```


**Verification (Java 21):** FlowGateway executable JAR rebuilt successfully; FlowConfig was built and its GitHub-backed config endpoint verified in the preceding change set. The unified runtime refactor ran 59 tests; 53 passed, including Kafka/PostgreSQL intake, retry, source-change reconciliation, same-ID Kafka/HTTP resolution, direct/pinned/latest routing, HTTP message actions, upload compatibility, history and tracing tests. Six existing BPMN contract assertions failed in `PaymentOutputTest` and `WorkflowContractTest`; the identical six failures were reproduced by running these tests in unchanged StarterService. There are no new failing tests. The mismatches concern `workerResult` versus `workerOutputData`, expected prior-output mappings, and the payment workflow's service-task count. Resolve the intended shared BPMN/worker contract before release; do not simply weaken the assertions. A live Camunda payment end-to-end test remains open.

**Failure-handling verification:** the Gateway executable JAR builds and 62 of 68 tests pass; the same six pre-existing BPMN assertions fail. The expanded integration test uses embedded Kafka and PostgreSQL with a simulated Camunda outage, and verifies null-payload rejection, real committed offsets, repeated failure upsert, raw binary metadata retention, recovery and operator discard. Nine additional unit tests exercise DB read/write failures, retry/terminal decisions, replay of terminal rows, process-local confirmed recovery and safe structured HTTP errors.

| Change set | Work | Exit criteria |
|---|---|---|
| 1. Capture behavior | Inventory handlers, headers, logs, HTTP responses, profiles, sample models and trace attributes | Characterization tests pin current behavior before refactoring |
| 2. Introduce ports | Add typed profile references, bindings, outcomes and runtime readers over existing stores | Kafka and HTTP profiles with equal numeric IDs resolve independently |
| 3. Consolidate commands | Extract a single Camunda command adapter and message factory | Version selection, tenant, message ID, TTL, correlation and tracing are preserved |
| 4. Migrate callers | Route Kafka, profile HTTP, uploads and manual tests through shared dispatch incrementally | Each request exercises exactly one dispatch path. Compare generated commands without double-sending live messages. |
| 5. Isolate lifecycle | Extract runtime registry, idempotent activation, startup restoration and periodic reconciliation | Repeated activation, missed events, restart, pause and shutdown have deterministic outcomes |
| 6. Verify and release | Run integration and failure tests, compare profiles and inspect one payment trace | Existing routes, history, Operate, Jaeger and the reference workflow still work |

Each change set should be independently reviewable and reversible. Keep the previous binary compatible with the schema during rollout. Drain listeners before rollback and investigate unknown command outcomes before replaying records.

### Test matrix

| Level | Cases |
|---|---|
| Domain | Invalid combinations, inactive profiles, pinned versus latest versions, missing correlation data |
| Contract | Compare serialized Kafka, HTTP, callback and manual envelopes. Check `@manual`, exact message keys and numeric types. |
| Integration | Embedded Kafka and PostgreSQL, Flyway upgrades, desired state restoration, consumer offsets and failure recovery |
| Camunda | Verify direct start keys, message acknowledgements, callback correlation, DMN inputs and named worker results against an isolated cluster |
| End to end | Use the [payment walkthrough](payment-initiation.md) with a mail sink. Verify one expected submission, instance history, worker spans and UI links. |
| Load and recovery | Compare throughput and tail latency with baseline. Restart a pod mid-delivery, interrupt PostgreSQL and measure recovery after a rebalance. |

Run `./gradlew clean test` and `docker compose -f Infrastructure/docker-compose.yml config --quiet` from the repository root. Keep live-cluster checks separate from unit test results. Preserve user-authored logs, BPMN resources and the payment example throughout migration.

### Later phases

1. **Flow Manager and Studio.** Introduce a draft store, management API and dedicated frontend. Migrate profile and message authoring before removing the old console.
2. **Flow Deploy and Control.** Add approved release manifests, promotion, runtime pointers, fleet status and rollback. Cut over only after design edits can no longer change live routes.
3. **Editors and transports.** Add the component registry, model editors, mapping previews and additional source adapters. Validate BPMN exports against the deployed engine version.
4. **Selective extraction.** Consider separate Gradle modules for Gateway core, bootstrap and adapters. Split services only when independent deployment or scaling is justified.

### Decisions to settle before production

- Which roles may approve, promote, replay and cancel in each environment?
- How long may Gateway run with cached configuration during a management outage?
- Which operations require a durable idempotency key and how long is replay evidence retained?
- How will version-sensitive message starts and DMN bindings be isolated during deployment?
- What are the drain deadline, retry budget, quarantine destination and recovery objectives per transport?

These decisions can evolve independently of the first Gateway refactor. The phase-one success criterion is one consistent runtime path for existing callers with a stable external contract.
