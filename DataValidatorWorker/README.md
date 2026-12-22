# Data Validator Worker

Camunda job worker that validates JSON payloads against schemas resolved from the DMN schema registry, produces validation output, and propagates workflow tracing through the common library.

Run `./gradlew :DataValidatorWorker:bootRun`. Tests: `./gradlew :DataValidatorWorker:test`.
