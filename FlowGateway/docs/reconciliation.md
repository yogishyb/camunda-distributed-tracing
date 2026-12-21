# Reconciliation and status semantics

## Why reconcile?

The worst failure window is between the create-instance command and the database commit. Even if an application crashes before any network send, PostgreSQL shows DISPATCHING, which is indistinguishable from a successful remote create with a lost response. Searching the eventually consistent Camunda index is useful positive evidence but not a definitive negative test.

When Kafka redelivers a stale DISPATCHING entry, the consumer claims it with a fresh token and performs one bounded indexed lookup using `flowIngestionId`, workflow and pinned version if configured. The Camunda supported search API is used instead of direct Elasticsearch-index queries; Gateway does not depend on an index name/schema. Completed instances are included; only roots count.

- A unique result: save ACCEPTED and the instance key, restore instance association.
- No result or search unavailable: persist the raw source record, code, initial due time and review deadline; mark UNKNOWN_RETRY_SCHEDULED; commit Kafka offset.
- Multiple/ambiguous results: manual review; no new command.

A timeout on the initial start directly schedules reconciliation rather than performing extra synchronous queries in the consumer.

```mermaid
stateDiagram-v2
    [*] --> RECEIVED
    RECEIVED --> DISPATCHING : atomic claim
    RECEIVED --> SYSTEM_REJECTED : invalid data
    DISPATCHING --> ACCEPTED : instance confirmed
    DISPATCHING --> RETRY_PENDING : definitive rejection
    RETRY_PENDING --> DISPATCHING : Kafka redelivery
    DISPATCHING --> UNKNOWN_RETRY_SCHEDULED : timeout or stale lease with no positive evidence
    DISPATCHING --> MANUAL_REVIEW_REQUIRED : multiple roots
    UNKNOWN_RETRY_SCHEDULED --> UNKNOWN_RETRY_SCHEDULED : bounded search + next due time
    UNKNOWN_RETRY_SCHEDULED --> ACCEPTED : unique root found
    UNKNOWN_RETRY_SCHEDULED --> MANUAL_REVIEW_REQUIRED : deadline or ambiguous result
    MANUAL_REVIEW_REQUIRED --> OPERATOR_CONFIRMED : verify instance key
    MANUAL_REVIEW_REQUIRED --> OPERATOR_REJECTED : explicit reason
```

## Status reference

| State | Meaning | Next processing |
|---|---|---|
| RECEIVED | Internal registration state within claim transaction | Claim or validation disposition; normally not externally visible. |
| DISPATCHING | Durable ownership of an attempted create or stale dispatch lookup | Wait while lease active; expired lease triggers lookup. |
| RETRY_PENDING | Engine explicitly rejected the command; no known acceptance | Kafka redelivery can claim and resend. |
| UNKNOWN_RETRY_SCHEDULED | Command outcome unknown; source bytes and schedule durable | Reconciliation search only, not automatic create retry. |
| ACCEPTED | Actual Camunda root instance key confirmed | Terminal for ingestion; process execution may still be active or incidented. |
| SYSTEM_REJECTED | Deterministically invalid input or topic-ID conflict | No retry; preserved for investigation. |
| MANUAL_REVIEW_REQUIRED | No conclusive search before deadline, multiple matches or unsafe legacy ambiguity | Halt automated reconciliation; operator must decide. |
| OPERATOR_CONFIRMED | Operator supplies a key verified by a unique matching indexed root | Terminal, restores history association. |
| OPERATOR_REJECTED | Operator explicitly closes the unresolved event without another start | Terminal; does not mean Camunda did not run and does not cancel anything. |

Operator acknowledgement/read is not a resolution; the states distinguish confirmed processing from deliberately closing an unresolved failure. Manual review can be visible after its Kafka offset was committed. Acceptance means instance creation, not workflow completion. An operator may also REJECT a definitively rejected RETRY_PENDING event to stop its Kafka retries; the offset advances on redelivery. A business replay of an unresolved event intentionally requires a separate future audited procedure; no force-resend API is introduced.

## Concurrent scheduled worker

Each Gateway pod starts a bounded reconciliation pool (default 3 workers). Scheduled ticks submit only to available worker slots. Each worker claims at most one due record per tick; pods share PostgreSQL for coordination:

1. In a short transaction select an eligible due row using `FOR UPDATE SKIP LOCKED`.
2. Write a new UUID lease token and database-clock expiry, increment reconciliation attempt count, then commit.
3. Execute a bounded Camunda search outside the transaction.
4. In a new transaction require the same unexpired token and expected status. Save acceptance, calculate next eligible check, or mark manual review.
5. Release the lease in the state update. A dead worker's lease expires so another worker can claim it.

The reconciliation deadline is the persisted handoff time plus per-connection review window. One search per claim avoids holding a worker for five minutes. Initial delay is exact, subsequent delays double up to configured maximum with bounded jitter (80–100% of the calculated ceiling, not below initial delay). The next check is capped at the deadline. At/after the deadline a final bounded lookup can confirm an instance; otherwise the record becomes manual-review-required. No search miss is a resend authorization.

Example: initial 5s, maximum 60s, review after 5 minutes. A temporary indexing failure can therefore be investigated while unrelated Kafka records continue. Multiple roots require immediate manual review.

A manual-review timestamp is persisted and a WARNING is logged on transition to manual review in scheduled reconciliation (or on immediate multiple-match review). Manual-review state is durable and queryable via the runtime API. Operational metrics are available; external alert delivery, escalation and read/unread tracking are future integrations, not implemented notification guarantees.

## Listener crash and delayed redelivery

The scheduled Kafka worker handles durable UNKNOWN_RETRY_SCHEDULED entries independently of listener health. A stale DISPATCHING entry is recovered on Kafka redelivery (its source bytes may not yet exist in PostgreSQL); if the local listener stopped or the pod crashed, manually restart on a healthy pod. There is no automatic listener restoration in this release. The separate architecture backlog records that trade-off.

## Safety invariants

- No external command while a DB row lock or transaction is held.
- No competing reconciliation updates after lease takeover; tokens fence stale updates.
- No automatic create command on search timeout, absence, lease expiry or unknown outcome.
- Persist failure and schedule before committing source offset; if that write fails, throw and let Kafka replay.
- Never interpret loss of a DB acceptance update as a known engine rejection.
- Do not hold an event indefinitely if search is unavailable; after the configured review deadline, display manual review.
- The original payload and binary/null/duplicate headers survive exceptional handoff. API summaries exclude these bytes.

## References

- [Camunda eventually consistent APIs](https://docs.camunda.io/docs/apis-tools/python-sdk/eventual-consistency/)
- [PostgreSQL locking clauses and SKIP LOCKED](https://www.postgresql.org/docs/current/sql-select.html#SQL-FOR-UPDATE-SHARE)
