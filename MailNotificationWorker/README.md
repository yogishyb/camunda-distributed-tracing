# Mail Notification Worker

Camunda job worker that sends workflow-generated email notifications using the configured mail service and reports job output and tracing context.

Run `./gradlew :MailNotificationWorker:bootRun` with mail settings configured. Tests: `./gradlew :MailNotificationWorker:test`.

The local job worker uses 16 handler threads and allows up to 32 active jobs. Set `CAMUNDA_CLIENT_EXECUTION_THREADS` and `CAMUNDA_CLIENT_MAX_JOBS_ACTIVE` to tune these limits; active jobs must be at least the thread count.
