# Flow Platform security — deferred non-functional requirements

**Status:** Deferred while core product functionality is completed. Mandatory before external/production exposure. This document records requirements, not implemented controls. Keep current unauthenticated development endpoints on trusted local/private networks; do not expose them to external clients.

## 1. Private Gateway and external ingress

- [ ] Flow Gateway remains a private runtime service. An external API gateway / authorized ingress is the only external route to business ingestion.
- [ ] Terminate/protect transport with TLS and restrict direct access to Gateway (including internal service-to-service paths); protect management and operational endpoints from external routing.
- [ ] Enforce appropriate request limits, timeouts, quotas and rate limits per client and connection.

## 2. Client identity and connection authorization

- [ ] Integrate with an identity provider (candidate: OAuth 2.0 client credentials for machine-to-machine clients). Validate trusted identity/token issuer, audience and lifetime; reject forged caller identity headers.
- [ ] Model client applications as registered identities, independent of connection profiles. Use stable issuer + client identifier rather than display names. Do not store OAuth client secrets in Gateway configuration or design drafts.
- [ ] Model the many-to-many client-to-HTTP-connection access grant, with active/revoked state and audit history. Default deny when a grant does not exist.
- [ ] Enforce the grant and deployed connection activity for every business-ingestion request, before idempotency lookup, dispatch or access to receipts/status. Knowing or guessing a connection name or identifier is not permission. Authentication alone is insufficient.
- [ ] Make grant management a Flow Manager administrative capability. Publish authorized runtime policy snapshots to Gateway without a synchronous Management call for every ingestion. Define revocation propagation, cache staleness and fail-closed behavior before enabling external clients.
- [ ] Decide idempotency scope for cross-client events: shared connection + business event ID, or client + connection + event ID. Keep identity scope stable through deployments and retention; no new bypass of existing deduplication guarantees.
- [ ] Restrict unrestricted start/file/simulation and other engine-oriented operations to trusted, separately authorized admin/operator paths. Business consumers only submit business payloads to permitted deployed connections.

## 3. Separate API security boundaries

| API class | Required principal |
|---|---|
| HTTP business ingestion / own receipt status | Explicitly authorized client application for the deployed connection |
| Authoring and configuration management | Designer/administrator |
| Release submission, approval and deployment | Appropriate distinct management roles; audited actions |
| Runtime activation, monitoring and simulation | Authorized runtime operator |
| Manual resolution / recovery | Explicit recovery permission, verified evidence and audited decision |
| Actuator / infrastructure diagnostics | Restricted internal monitoring/service identities |

- [ ] Protect stored failure payloads, design artifacts, configuration secrets and credentials. No raw credentials, tokens, idempotency keys or sensitive payloads in application logs or public responses.
- [ ] Record identity, target connection, decision, outcome, time and operator action metadata without leaking secrets; enforce retention and access rules for audit data.
- [ ] Tests: unauthenticated request rejected; client A cannot send to or inspect connection B; inactive and revoked grants denied; guessed IDs, stale policy, wrong audience, and direct network bypass rejected; authorized submission and recovery preserve existing idempotency; external clients cannot access administrative or monitoring APIs.

## Functional work is not blocked in local development

Continue the shared FlowUI, Studio message/connection/mapping authoring, Manager design revisions, release validation and deployment, and Gateway operational monitoring. Keep the profile-driven HTTP ingestion API functional design separate from this security implementation. Do not expand external access until this production security gate is met.

Distributed Kafka listener ownership remains a separate [deferred architecture backlog](../FlowGateway/docs/architecture-backlog.md).
