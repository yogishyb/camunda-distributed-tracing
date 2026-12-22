# Recovery configuration and runtime API

## Configuration ownership

Gateway's local `application-local.yml` defines application bounds and defaults. A connection's recovery policy is business/runtime metadata in PostgreSQL, not in Git configuration. In future, Studio will validate these fields and show exactly how the deduplication hash is derived.

Default platform properties:

| Property under `inbound.recovery` | Value | Meaning |
|---|---:|---|
| min-delay-ms | 1000 | Minimum first retry/lookup delay |
| max-delay-ms | 60000 | Maximum first or subsequent lookup delay |
| default-initial-delay-ms | 5000 | Default first reconciliation check |
| default-max-delay-ms | 60000 | Default backoff ceiling |
| default-review-after-ms | 300000 | Default manual-review deadline |
| max-review-after-ms | 300000 | Maximum allowed per-profile window (5 minutes) |
| dispatch-timeout-ms | 30000 | Keyed direct-start command timeout |
| dispatch-lease-ms | 120000 | Dispatch ownership lease; must exceed command timeout |
| reconciliation-lease-ms | 30000 | Search ownership lease; must exceed search timeout |
| search-timeout-ms | 3000 | Bounded indexed lookup |
| poll-interval-ms | 1000 | Worker scheduling tick |
| workers | 3 | Concurrent workers per Gateway pod (1–32) |

Platform defaults are adjustable by application operators. Connection config requires min <= initial <= max <= review window <= platform max review. Platform validation rejects invalid settings, not silently clamps them. Existing policies are snapshotted per ingestion event; platform bound changes should be coordinated with existing stored policies rather than silently alter pending events.

Existing profiles default to RECORD without an explicit policy row. Configure before activating ingestion. Deactivate a profile before modifying policy; identity strategy/source/selector cannot change after the first canonical event. Delay modifications affect new events only. Kafka redelivery after definite rejection uses existing `inbound.retry-interval-ms` rather than this asynchronous reconciliation window.

## Recovery API

All routes relative to Gateway context path. `{profileId}` is Kafka connection profile ID. HTTP profile routes accept optional durable request keys; see [HTTP idempotency](http-idempotency.md). Manual uploads retain their existing behaviour.

| Method and path | Purpose |
|---|---|
| GET `/api/inbound/profiles/{profileId}/recovery-policy` | Effective policy |
| GET `/api/inbound/profiles/{profileId}/recovery-policy/limits` | Platform bounds and defaults for future UI |
| PUT `/api/inbound/profiles/{profileId}/recovery-policy` | Configure policy on inactive profile |
| GET `/api/inbound/profiles/{profileId}/ingestions?failuresOnly=true&limit=25&before=...` | Paginated ledger or failure-only history |
| GET `/api/inbound/profiles/{profileId}/ingestions/{ingestionId}` | Record details and up to 100 physical receipts |
| POST `/api/inbound/profiles/{profileId}/ingestions/{ingestionId}/resolve` | Resolve manual-review record or reject a known-failure pending record |

Example topic mode policy:

```json
{
  "deduplication": "TOPIC",
  "idSource": "JSON_POINTER",
  "idSelector": "/eventId",
  "initialDelayMs": 5000,
  "maxDelayMs": 60000,
  "reviewAfterMs": 300000
}
```

For record mode send `"deduplication":"RECORD"` and null ID source/selector. For HEADER provide a header name, for KAFKA_KEY omit selector. The future UI should explain scope/hash fields and reject missing/invalid ID configuration.

Example explicit operator resolution:

```json
{"action":"CONFIRM","reason":"Verified existing process", "processInstanceKey":"90071992547409931"}
```

```json
{"action":"REJECT","reason":"Business owner closed the unresolved event"}
```

CONFIRM checks Camunda for a uniquely matching root for the ingestion ID and verifies the supplied key; REJECT accepts no key. Reasons are mandatory, and only MANUAL_REVIEW_REQUIRED can be confirmed. REJECT can also close a RETRY_PENDING record, in which case the offset advances on redelivery. No action cancels an already running instance or resends. Large keys/offsets are strings in read responses. Preserve the returned pagination cursor as an opaque string; URL-encode it.

## Local listener lifecycle

Create a Kafka profile with optional integer `concurrency` (default 1, range 1–64); V6 adds the field with a backward-compatible default. PUT `/api/inbound/profiles/{id}/active` with true or false directly starts/stops the receiving pod's container. For multi-pod tests target the owning pod to stop; a non-owning pod returns 409 instead of pretending to stop it. No listener automatically starts after pod restart. See [deferred architecture backlog](architecture-backlog.md).

V7 adds the HTTP operation table; V5 and V6 remain additive migrations.

## Migration from V4

The original `kafka_dead_letter` and legacy `/api/inbound/profiles/{profileId}/failures` endpoints remain for historical records. New Kafka ingestion writes V5's ledger and logical `ingestion_dead_letter` view (filter via `/ingestions?failuresOnly=true`). Future runtime screens should combine legacy history only if needed and use V5 as the authoritative current state. Old terminal dispositions are honored. Once a V4 record is represented in V5, use the V5 resolution API rather than legacy discard. On redelivery an old pending record without a V5 receipt is conservatively assigned manual review (legacy commands did not include the ingestion ID). It is not blindly retried.

No Studio UI or security layer has been added. Treat the endpoints as trusted local administration only until authentication, authorization, data retention, payload encryption/redaction, operator identity audit and alert delivery are implemented. DB snapshots/backups and retention must cover the ledger and failed payloads precisely because Kafka offsets for handoffs may already be committed. No automatic cleanup is provided: deleting rows can defeat deduplication.

## Verification

Run `./gradlew :FlowGateway:bootJar :FlowGateway:test`. Test scenarios include real PostgreSQL migration, competing cross-partition claims, conflicting or absent business IDs, lease fencing/takeover, missed lookup versus positive recovery, deadline review, operator closure, durable handoff and actual Kafka committed offsets; Camunda is simulated in integration tests. Live engine search behavior and production throughput/retention remain separate validation tasks.

See the current [validation record](../README.md#validation-record-2026-12-21) for test results and build limitations.
