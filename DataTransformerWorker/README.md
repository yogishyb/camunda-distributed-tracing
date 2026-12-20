# Data Transformer Worker

Camunda job worker that applies JSLT mappings to workflow data and returns transformed results for downstream steps. Uses the shared workflow variable and tracing contract.

Run `./gradlew :DataTransformerWorker:bootRun`. Tests: `./gradlew :DataTransformerWorker:test`. See [transformation examples](../docs/transformer.md).
