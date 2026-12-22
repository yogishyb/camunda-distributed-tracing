# Mail Notification Worker

Camunda job worker that sends workflow-generated email notifications using the configured mail service and reports job output and tracing context.

Run `./gradlew :MailNotificationWorker:bootRun` with mail settings configured. Tests: `./gradlew :MailNotificationWorker:test`.

The local job worker uses 16 handler threads and allows up to 32 active jobs. Set `CAMUNDA_CLIENT_EXECUTION_THREADS` and `CAMUNDA_CLIENT_MAX_JOBS_ACTIVE` to tune these limits; active jobs must be at least the thread count.

### SMTP connection reuse

Each worker process logs in on its first send and sends one message at a time on that connection. Subsequent jobs check the connection before sending. The worker reconnects if the server closed the connection and closes it on shutdown. Extra handler threads can prepare messages concurrently, but they share the same SMTP connection.

After an authentication failure such as Gmail `454 4.7.0`, the worker pauses new login attempts for `SMTP_AUTH_BACKOFF` (default `15m`). Camunda schedules affected jobs for retry after that delay while retries remain. Each failure consumes a retry. The pause is local to the process and resets on restart. Gmail may need longer to lift a temporary limit.

If an SMTP send fails after submission, the worker closes the connection and leaves retries to Camunda. A lost acknowledgement can still lead to duplicate mail. Check delivery before manually retrying an uncertain send.

The tests use mocks and a loopback SMTP server. They do not contact Gmail or deliver email.

### Planned circuit breaker and worker admission control

See [SMTP circuit breaker design](docs/smtp-circuit-breaker.md). Authentication cooldown already prevents repeated login attempts locally; the next enhancement stops acquiring new jobs during an outage, defers already-activated unsent jobs without burning retries, and probes SMTP before resuming. This is planned, not implemented.
