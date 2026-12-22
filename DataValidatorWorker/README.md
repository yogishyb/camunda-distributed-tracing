# Data Validator Worker

Camunda job worker that validates JSON payloads against schemas resolved from the DMN schema registry, produces validation output, and propagates workflow tracing through the common library.

Run `./gradlew :DataValidatorWorker:bootRun`. Tests: `./gradlew :DataValidatorWorker:test`.

The local job worker uses 4 handler threads and allows up to 32 active jobs. Set `CAMUNDA_CLIENT_EXECUTION_THREADS` and `CAMUNDA_CLIENT_MAX_JOBS_ACTIVE` to tune these limits; active jobs must be at least the thread count.
