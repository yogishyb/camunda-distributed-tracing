# Camunda Distributed Tracing

Follow a payment from a Kafka record or HTTP upload through schema validation, JSON transformation and email delivery. Open the process instance in Operate to see **what ran**, then follow its spans in Jaeger to see **where time was spent**.

This Java 21 and Spring Boot project demonstrates how independently deployed Camunda 8 workers share business state and a trace across asynchronous job boundaries.

[▶ Watch Yogish’s project video on YouTube](https://youtu.be/kYmRfX9UjBQ)

[First run](#first-run) · [Payment walkthrough](docs/payment-initiation.md) · [Architecture](docs/architecture.md) · [Worker contract](docs/worker-contract.md) · [Troubleshooting](docs/payment-initiation.md#troubleshooting)

## How a payment moves through the system

```mermaid
flowchart TD
    K[Kafka topic] --> S[StarterService]
    H[HTTP request or console upload] --> S
    S <-->|Resolve profile and record instance| P[(PostgreSQL)]
    S -->|Start process| Z[Camunda 8.10 / Zeebe]
    Z -->|1. Validate| V[DataValidatorWorker]
    V -->|Select schema| D[DMN decision]
    Z -->|2. Transform| T[DataTransformerWorker]
    T --> J[Inline JSLT to HTML]
    Z -->|3. Notify| M[MailNotificationWorker]
    M --> SMTP[SMTP server]
```

The numbered jobs run in sequence. Zeebe coordinates them through BPMN. The workers never need each other's network addresses. A shared OpenTelemetry library connects their spans. The [architecture guide](docs/architecture.md) covers trace propagation, persistence and delivery guarantees.

## First run

Use **kafka-intake** for a first check. It ends immediately and requires no workers, DMN, SMTP credentials or email recipient.

1. Install JDK 21, Docker with Compose v2 and Camunda Modeler. Run the following from the repository root. On Windows use `gradlew.bat`.

   ```bash
   docker compose -f Infrastructure/docker-compose.yml up -d
   docker compose -f Infrastructure/docker-compose.yml ps -a
   ./gradlew :StarterService:bootRun
   ```

2. Wait for PostgreSQL, Kafka and Camunda to be ready. An exited `elasticsearch-init` with code 0 is expected. StarterService runs Flyway on startup.
3. Deploy [kafka-intake.bpmn](CamundaModeler/BPMN/kafka-intake.bpmn) from Modeler to the local cluster. The host endpoints are `http://localhost:26500` for gRPC and `http://localhost:8088` for REST.
4. In [Kafbat](http://localhost:8085), create topic `claims` with one partition and replication factor 1.
5. In the [workflow console](http://127.0.0.1:8080/start-service/), create message definition `CLAIM_RECEIVED`, version 1, with sample `{"claimId":"C001"}`. Create and activate a Kafka profile using the settings below.

   | Setting | Value |
   |---|---|
   | Name / cluster | `Claims intake` / `local` |
   | Topic / consumer group | `claims` / `claims-intake-v1` |
   | Message definition | `CLAIM_RECEIVED` v1 |
   | Process ID / version | `kafka-intake` / latest |

6. Once the profile shows **Listening**, publish `{"claimId":"C001"}` to the topic in Kafbat. Click the profile name and refresh after Camunda indexes the instance. Open the instance key in Operate and check `MESSAGES_DATA.CLAIM_RECEIVED.payload`. The expected state is **Completed**.

**Send payload** starts a real instance directly and immediately returns a clickable key. Use Kafbat to exercise Kafka consumption, headers and offsets. Using both paths creates two instances.

## Explore the full workflow

Start with the [payment initiation walkthrough](docs/payment-initiation.md). It includes the exact BPMN and DMN files, a synthetic request, expected variables, and instructions for testing with an SMTP sink.

> [!WARNING]
> The mail worker calls SMTP even though it returns `SIMULATED`. Replace the sample recipient with a test address and use a local mail sink. The local console and cluster are for trusted development environments. Use synthetic data because payloads can appear in logs and Operate.

## Developer guide

| I want to… | Start here |
|---|---|
| Understand service boundaries and the trace pipeline | [Architecture](docs/architecture.md) · [Tracing implementation](docs/distributed-tracing.md) |
| Configure ingress or debug history | [Kafka profiles](docs/kafka-inbound.md) · [HTTP profiles](docs/http-profiles.md) |
| Build a worker or inspect variables | [Worker contract](docs/worker-contract.md) · [Process JSON](docs/Camunda_Workflow_JSON_Structure.md) |
| Understand mapping choices | [JSLT design](docs/transformer.md) · [Design discussion](design-discussion/README.md) |
| Manage the local environment | [Infrastructure](docs/infrastructure.md) · [Networking](docs/networking.md) · [Observability](docs/observability.md) |
| Build and test | [Gradle modules](docs/gradle.md) · [Build configuration](build.gradle) |

## Local verification

```bash
./gradlew clean test
docker compose -f Infrastructure/docker-compose.yml config --quiet
docker compose -f Infrastructure/docker-compose.yml stop
```

Run the tests as a non-root user for embedded PostgreSQL. Test reports are under each module's `build/reports/tests/test/index.html`. The integration suite uses embedded Kafka and PostgreSQL. A passing suite alone cannot confirm a deployment, SMTP delivery or exported spans.

| Local tool | What to check |
|---|---|
| [Workflow console](http://127.0.0.1:8080/start-service/) | Profiles, activation, manual uploads and history |
| [Kafbat](http://localhost:8085) | Topics, records, groups and lag |
| [Operate](http://localhost:8088/operate) | BPMN execution, incidents and variables |
| [Jaeger](http://localhost:16686) | Trace search, span timings and errors |
| [Kibana](http://localhost:5601) | Elasticsearch data and diagnostics |
