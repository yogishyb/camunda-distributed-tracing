# Data Transformer Worker

Camunda job worker that applies JSLT mappings to workflow data and returns transformed results for downstream steps. Uses the shared workflow variable and tracing contract.

Run `./gradlew :DataTransformerWorker:bootRun`. Tests: `./gradlew :DataTransformerWorker:test`. See [transformation examples](../docs/transformer.md).

The local job worker uses 4 handler threads and allows up to 32 active jobs. Set `CAMUNDA_CLIENT_EXECUTION_THREADS` and `CAMUNDA_CLIENT_MAX_JOBS_ACTIVE` to tune these limits; active jobs must be at least the thread count.
