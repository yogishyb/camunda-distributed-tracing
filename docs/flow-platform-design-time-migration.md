# Design-time and runtime separation — implementation increment

This supplements [the platform proposal](flow-platform-proposal.md) with the current shared FlowUI and Spring Boot hosting model.

**Local development decision:** the ownership table below describes the future target, not a required local deployment topology. Keep connection profiles, message definitions and related configuration authoring in Gateway itself for now, including new transport connectors. Flow Studio remains useful for standalone BPMN modeling. Gateway must not require Flow Studio, Flow Manager, Flow Deploy or FlowConfig for authoring/testing. Defer moving editors and persistence to the design-time services until runtime capability, release publication and migration are verified.

| Responsibility | Owner |
|---|---|
| BPMN, message, connection and mapping editing | Flow Studio, a workspace in shared FlowUI |
| Persistent drafts and immutable revisions | Flow Manager / Designer |
| Manifest submission, review and release journal | Flow Manager / Deploy |
| Verified engine deployment and runtime publication | Flow Deploy (next milestone, not implemented here) |
| Runtime profiles, activation, simulation, ingestion and monitoring | Flow Gateway (legacy authoring retained temporarily) |

The first management increment has no runtime writes. The dedicated Manager database stores draft revisions and review manifests; Studio optionally calls it through fixed same-origin routes. Gateway continues reading its existing runtime database with no synchronous dependency on Manager or Studio.

## Future migration order (deferred for connection/message/mapping authoring)

1. Persist design revisions and pin manifest items to immutable revisions; local review-only workflow.
2. Add typed message and connection editors (reuse forms from Gateway where suitable), mapping authoring with preview, and BPMN design validation. Resolve references by immutable artifact revision, not mutable latest values.
3. Agree runtime publication contract: environment target registry, authorized approval, dependency manifest and version selection. Add engine deployment with verified receipt, durable release state and explicit handling of uncertain outcomes.
4. Publish runtime configuration only after verified deployment. Do not start listeners automatically; keep activation separate. Protect existing profile IDs and deduplication semantics.
5. Support migration/rollback and prove feature parity. Only then remove transitional Gateway creation and editing routes/UI.

Flow Deploy is a logical package in Flow Manager for this increment, matching the proposal; no separate service is needed yet. Distributed listener ownership stays deferred. Local review is unauthenticated and is not production authorization.

Security is a deferred non-functional workstream during local product development. See the [platform security backlog](flow-platform-security-backlog.md) for private Gateway exposure, client identity, connection-level authorization and the production security gate.

For the consolidated functional priorities and acceptance checks, see the [Flow Platform product roadmap](flow-platform-roadmap.md).
