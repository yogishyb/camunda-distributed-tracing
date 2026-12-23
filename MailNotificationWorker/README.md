# Mail Notification Worker

Camunda job worker that sends workflow-generated email notifications using the configured mail service and reports job output and tracing context.

Run `./gradlew :MailNotificationWorker:bootRun` with mail settings configured. Tests: `./gradlew :MailNotificationWorker:test`.

The local job worker uses 16 handler threads and allows up to 32 active jobs. Set `CAMUNDA_CLIENT_EXECUTION_THREADS` and `CAMUNDA_CLIENT_MAX_JOBS_ACTIVE` to tune these limits; active jobs must be at least the thread count.

### SMTP connection reuse

Each worker process logs in on its first send and sends one message at a time on that connection. Subsequent jobs check the connection before sending. The worker reconnects if the server closed the connection and closes it on shutdown. Extra handler threads can prepare messages concurrently, but they share the same SMTP connection.

### SMTP circuit breaker

The worker opens its local circuit immediately on authentication rejection and after ten actual pre-submission connection failures within thirty seconds. While open, a scheduler pauses **only the mail job registration** (within its next check, subject to in-flight activation). Jobs already activated and definitely not submitted are deferred with the same positive Zeebe retry count. An actual failed login/connection can consume one retry. After the cooldown a single SMTP connection/authentication probe runs without sending email. Success resumes the registration; failure reopens the circuit. No handler sleeps during cooldown.

| Environment variable (local profile) | Default |
| --- | --- |
| SMTP_AUTH_BACKOFF | 15m |
| SMTP_CONNECTION_FAILURE_THRESHOLD | 10 |
| SMTP_CONNECTION_FAILURE_WINDOW | 30s |
| SMTP_CONNECTION_BACKOFF | 30s |
| SMTP_CIRCUIT_CHECK_INTERVAL_MS | 1000 |
| SMTP_JMX_METRICS_ENABLED | false |

The circuit is process-local and resets on restart. Other replicas can still acquire jobs; coordinated provider-wide admission remains deferred. The first implementation uses fixed cooldowns, not exponential backoff or jitter.

Once submission is attempted, an SMTP exception is treated conservatively as an uncertain delivery outcome and creates a Zeebe incident for operator verification before retrying. This does not guarantee exactly-once email delivery (e.g. lost Zeebe completion acknowledgement or activation expiration). The existing BPMN result `SIMULATED` remains unchanged until the shared output contract is updated.

Micrometer metrics include `smtp.circuit.state` (0=CLOSED, 1=OPEN, 2=HALF_OPEN), connection attempts and failures, auth failures, deferred jobs, probe outcomes, accepted/uncertain sends. Local JMX export is opt-in; no new HTTP management endpoint is introduced. Central monitoring and alerting are pending.

Tests use mocks and a loopback SMTP server. They do not contact Gmail or deliver email.

See [SMTP circuit breaker design](docs/smtp-circuit-breaker.md) for the acceptance criteria and remaining validation.
