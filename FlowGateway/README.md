# Flow Gateway

Independent runtime intake module for Kafka, HTTP and manual uploads, Camunda starts and correlation, instance history and tracing. This migration baseline copies StarterService behavior and tests; Java package renaming and internal consolidation remain follow-up work.

Start FlowConfig, create a separate PostgreSQL database named flow_gateway owned by the configured database user, then run `./gradlew :FlowGateway:bootRun`. Local URL: http://localhost:8081/start-service/. Avoid overlapping active Kafka routes with StarterService. Run `./gradlew :FlowGateway:test`.
