# Delivery, deduplication and safe retry

## Problem

Kafka may redeliver an offset after consumer failure or rebalance. An upstream producer may also publish the same business event more than once, including to different partitions. Finally a Camunda start can succeed while its response or the following database update is lost. A retry of that command could start a second instance.

These are separate problems. The ledger controls duplicate dispatch, but does not create an atomic transaction across Kafka, PostgreSQL and Camunda or guarantee exactly-once business effects.

## Identity

Every physical Kafka record has a SHA-256 identifier over length-prefixed UTF-8 fields, including a type prefix. Record mode hashes:

```text
RECORD, profile ID, cluster alias, consumer group, topic, partition, offset
```

Topic mode instead hashes:

```text
TOPIC, profile ID, cluster alias, consumer group, topic, ID source, ID selector, event ID
```

The ID source is a Kafka key (binary-safe SHA-256), a uniquely occurring non-blank UTF-8 header, or a JSON pointer selecting a non-blank string. A stable upstream event ID must be unique for the profile/topic namespace. If multiple producers reuse IDs, supply a stable namespaced ID such as `producerId:eventId`. Identical payload bytes by themselves are not an event ID. JSON pointer example: `/eventId`. The raw key/identifier is not exposed in runtime APIs; hashes are identifiers, not encryption.

Both modes track every physical receipt independently. In topic mode, offset 105 in partition 0 and offset 203 in partition 1 with event ID E1 map to one canonical ingestion row and only one active dispatch claim. A second record with the same event ID but different payload bytes is system-rejected as `EVENT_ID_CONFLICT`. This deliberately treats byte changes (even JSON formatting) as a conflict, rather than silently discard a possibly different business event. Missing/ambiguous identifiers are system-rejected. Null, zero-byte, whitespace-only, invalid UTF-8 and oversized (over 256 KiB) payloads are likewise terminal.

Kafka cluster alias and topic name are the current identity scope; an operator must use a new profile or identity namespace when recreating topics/repointing aliases to avoid offset reuse. Topic ID/cluster incarnation tracking is future work. Changing dedup mode or selector after any ledger entry exists is prohibited; create a new profile with an explicitly planned cutover. Dedup records must be retained for the desired replay horizon.

## Dispatch transaction boundaries

```mermaid
sequenceDiagram
    participant K as Kafka consumer
    participant P as PostgreSQL
    participant C as Camunda
    K->>P: TX1 register receipt, lock canonical row, claim DISPATCHING + token/expiry
    P-->>K: Commit and release locks
    K->>C: Create instance with flowIngestionId
    alt Confirmed result
        C-->>K: Instance key
        K->>P: TX2 save ACCEPTED and instance association
        P-->>K: Commit
        K->>K: Commit Kafka offset
    else Definitive rejection
        C-->>K: Explicit command rejection
        K->>P: TX2 RETRY_PENDING and failure evidence
        P-->>K: Commit
        K->>K: Throw; leave Kafka offset uncommitted
    else Unknown command outcome
        C--xK: Timeout or lost response
        K->>P: TX2 raw source bytes and UNKNOWN_RETRY_SCHEDULED
        P-->>K: Commit
        K->>K: Commit Kafka offset
    end
```

Initial insertion and ownership claim are one transaction. Row locks are never held while calling Camunda. The canonical primary key and physical receipt primary key prevent concurrent duplicate claims. A token and absolute database-clock expiry fence later updates. An in-flight duplicate waits (does not dispatch or acknowledge) until a valid disposition appears. An expired DISPATCHING lease authorizes a lookup, never a replacement create command.

The configured workflow/message binding is frozen in the entry. Explicit numeric versions remain pinned. LATEST retains the original selector; a *definitively rejected* command retried after deployment can resolve a newer version. A deployment-key snapshot for LATEST is future work. Unknown outcomes never resend.

## Acknowledgement matrix

| Situation | Durable result | Kafka offset |
|---|---|---|
| New valid event, Camunda confirms start | ACCEPTED with actual key | Commit after DB commit |
| Replay of already accepted event | Existing ACCEPTED / OPERATOR_CONFIRMED | Commit, no new command |
| Another pod still holds dispatch lease | DISPATCHING | Do not commit; wait/replay |
| Explicit command rejection, fixable configuration | RETRY_PENDING with failure evidence | Do not commit; Kafka retry interval |
| Timeout, transport loss, unknown engine response | UNKNOWN_RETRY_SCHEDULED with raw bytes and schedule | Commit after DB handoff |
| Stale DISPATCHING, indexed unique root found | ACCEPTED | Commit after DB commit |
| Stale DISPATCHING, no indexed match or search unavailable | UNKNOWN_RETRY_SCHEDULED | Commit after DB handoff |
| Stale DISPATCHING, multiple roots found | MANUAL_REVIEW_REQUIRED | Commit after failure evidence stored |
| Null/empty/oversized/invalid ID/payload/conflict | SYSTEM_REJECTED | Commit after DB commit |
| DB cannot read/write claim, acceptance or handoff | No durable decision | Do not commit |
| Existing unknown/manual/rejected state | Durable DB owns unresolved/rejected event | Commit; no resend |
| Operator explicitly rejects RETRY_PENDING | OPERATOR_REJECTED | Commit on redelivery |

This is a change from the V4 policy (all retryable failures kept Kafka offsets uncommitted). Only uncertainty is handed off so a slow index lookup does not block later events. Confirmed recoverable rejections still retry via Kafka and can block the partition, and a brief live-lease wait can do the same. There is no promise of strict business order after an unknown event is handed off. Workflows needing strict ordered execution need a separate ordering strategy; do not enable independent follow-on processing for those contracts without review.

## Durable records

Flyway V5 creates:
- `ingestion_record`: canonical event, identity, workflow binding, attempts, state, timing, failure metadata, and raw failed payload/key/header snapshot.
- `ingestion_receipt`: physical Kafka source record, offset, timestamp and linkage to canonical event.
- `kafka_ingestion_policy`: business settings, stored with the connection.
- `ingestion_dead_letter`: logical DLQ view of V5 records with a recorded failure, including history of recovered records.

`kafka_dead_letter` (V4) is retained as legacy history; see [migration and APIs](recovery-operations.md). Normal accepted events do not have raw source bytes copied into a second queue. All failure data is bounded by source size limits and broker limits; plan retention, access control and database capacity before production.

## Exactly-once limitation

Indexed evidence can prove a matching instance exists, but lack of evidence cannot prove it was not created. Camunda message-ID and business-ID features have scope/lifetime limitations; we retain direct-start BPMN compatibility. The reconciliation worker never automatically sends a second create. Even a lease cannot fence a command already accepted by a remote engine. Gateway explicitly disables the Camunda SDK default gRPC retry service policy and environment overrides (addresses come from Spring properties). Transparent transport behavior and external business effects still need live engine verification. Do not overwrite the reserved root variable flowIngestionId in BPMN. True business-level idempotency may require a future BPMN admission worker and per-side-effect idempotency.
