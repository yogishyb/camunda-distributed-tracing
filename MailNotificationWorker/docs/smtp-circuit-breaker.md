# SMTP circuit breaker and Zeebe job admission

**Status:** Initial process-local implementation. Live Zeebe validation and full Gradle test execution remain pending. Do not change BPMN contracts or send real external mail in automated tests.

## Previous implementation (before this increment)

`EmailService.send` is synchronized across the reusable SMTP transport. The first authentication failure sets `nextLogin` and closes the transport; later requests during the configured `SMTP_AUTH_BACKOFF` (default 15 minutes) throw locally before another SMTP login. This already prevents a 10,000-request login storm on one process (but not across replicas). The mail worker still receives activated jobs, and `AbstractJobHandler` decrements remaining retries on every exception (including the locally paused attempts). Default worker concurrency is 16 handler threads, up to 32 activated jobs. There is no explicit circuit state, admission pushback, threshold for other pre-send failures, or scheduled recovery independent of queued jobs.

## Target behavior

Scope a breaker to the configured SMTP provider/account (not recipient or process instance). For the existing single-account process, implement one local circuit first.

| State | Behavior |
|---|---|
| CLOSED | Admit bounded active jobs; reuse authenticated transport. |
| OPEN | No login or send attempt, stop acquiring new mail jobs, record open deadline and reason. Handle already-activated jobs safely. |
| HALF_OPEN | Permit exactly one bounded non-delivery SMTP connect/authentication probe. Other work remains deferred. Successful probe closes the circuit and resumes polling; failure reopens it with cooldown. |

Suggested configurable starting policy (not agreed production tuning): open immediately for definite SMTP authentication rejection; use the existing 15-minute auth cooldown (provider-specific). For other transient **pre-send** connection failures, open after 10 actual failures in a rolling 30-second window and initially wait 30 seconds before probing. The initial implementation uses fixed cooldowns; bounded backoff/jitter for repeat outages and a maximum deferral/alert policy remain follow-up work. Circuit short-circuits are not actual failure attempts and must not count toward the threshold. Permanent configuration problems need attention; payload/recipient-specific rejection does not imply provider outage.

Do not use a probe that sends a business email. Do not automatically treat an uncertain SMTP send outcome as a pre-send rejection or success; preserve evidence and define duplicate notification prevention/recovery separately.

## Zeebe integration

- Zeebe does not expose a global business-dependency circuit-breaker command in the documented job activation/fail interfaces. FailJob retryBackOff is per activated job. A positive retries value is required for the job to become activatable again; zero creates an incident. See [Zeebe RPCs](https://docs.camunda.io/docs/apis-tools/zeebe-api/gateway-service/#failjob-rpc) and [job workers](https://docs.camunda.io/docs/components/concepts/job-workers/).
- Java job workers request jobs through the client. A worker lifecycle controller can stop activation by closing the affected JobWorker and recreating it on recovery; it should leave the CamundaClient and unrelated worker types running. See [Java job worker](https://docs.camunda.io/docs/apis-tools/java-client/job-worker/). Existing shared handler already registers/closes a JobWorker. Verify exact close/queued-job semantics for the repository client version; do not assume close cancels or releases already activated jobs.
- Coordinate lifecycle from a scheduler/controller outside active handler callbacks and avoid blocking/deadlocking worker threads. Make close/open idempotent and race-safe; stop scheduled resume on application shutdown. Account for polling/streaming in flight and drain/activation timeouts.
- For an already activated job that is **definitely not submitted to SMTP** because the circuit is open, send a FailJob with the same positive remaining retry count and backoff until circuit deadline (bounded/jittered to avoid a retry burst). Preserve real attempt accounting and incident semantics; never complete a deferred job. If fail acknowledgement is lost, activation timeout/reassignment remains a possibility. Do not indefinitely reset retries after real send failures.
- A real connection/auth failure may be counted according to retry policy. Distinguish it from the dedicated circuit-open/deferred outcome in the shared job handler; existing worker types keep their current retry semantics.
- Jobs not activated by any healthy worker wait in Zeebe. Another worker/pod may still claim jobs while one circuit is OPEN; pause of one local handle is not global throttling. Start with per-process state; assess shared state keyed by provider/account and guarded probe ownership across replicas separately before production-wide coordination.
- Do not sleep in handler threads, open/close the whole Camunda client, or allow a backlog to exhaust all business retries merely because admission is suspended.

## Implementation increment

- Added a process-local rolling-window circuit, immediate auth rejection handling, and independent half-open probe scheduler.
- Shared handler recognizes explicit pre-execution deferral without reducing retry count; unrelated worker failure behavior stays unchanged.
- Post-submission errors create an incident rather than automatically resubmitting email. Zeebe at-least-once semantics still require separate deduplication/reconciliation.
- Added sanitized circuit transition logging, Micrometer state and counters, and optional local JMX export.
- Added unit tests for concurrency, rolling window, single probe, repeated probe failure, admission lifecycle, retry preservation and uncertain delivery. The existing loopback server test remains in place.
- A dependency-free Java 21 state machine smoke test passed; Gradle distribution download was blocked by the execution environment. Full Gradle and live Zeebe validation remain required before merging. Backoff jitter, maximum deferral policy, central metrics/Flow Gateway display and multi-pod coordination remain open.

## Acceptance criteria and tests

- [ ] Concurrent burst of 10,000 jobs with bad credentials causes bounded actual login attempts (one per process until auth cooldown), not 10,000 SMTP requests; no live external SMTP.
- [ ] Ten actual transient pre-send connection failures in 30 seconds open circuit; success, time window and failure classification validated with injected clock.
- [ ] During OPEN no send/login and no new acquisitions by that worker after in-flight activation is drained; already activated short-circuited jobs get backoff with unchanged positive retries.
- [ ] One half-open login probe; successful probe resumes a single registration, failure reopens, no parallel probe or registration leaks. Shutdown prevents reopening.
- [ ] Verify Zeebe job backlog and in-flight state with supported Java client and local engine, including lost fail acknowledgement/job timeout. With two pods, explicitly demonstrate local scope.
- [ ] Test transient failures, auth rejection, malformed/per-message errors, uncertain send outcome and SMTP session reuse. Never automatically resend on ambiguous acceptance.
- [ ] Expose per-worker circuit state, open duration/reason category, actual attempts, skipped jobs, probe outcomes, resume count and backlog/alert signals without credentials or business data. Add sanitized logs and local test-server coverage.

Implementation is a resilience/product validation task (not part of deferred external API security). The threshold/windows are starting proposals; confirm provider constraints before production. Existing retry metadata and UI job countdown must remain accurate.
