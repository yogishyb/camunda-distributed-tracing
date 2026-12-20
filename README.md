# Camunda Distributed Tracing

Follow a payment from a Kafka record or HTTP upload through schema validation, JSON transformation and email delivery. Open the process instance in Operate to see **what ran**, then follow its spans in Jaeger to see **where time was spent**.

This Java 21 and Spring Boot project demonstrates how independently deployed Camunda 8 workers share business state and a trace across asynchronous job boundaries.

[▶ Watch Yogish’s project video on YouTube](https://youtu.be/kYmRfX9UjBQ)

[Project URLs](#project-urls) · [Docker commands](#docker-commands) · [Run applications](#run-applications) · [First run](#first-run) · [Payment walkthrough](docs/payment-initiation.md) · [Architecture](docs/architecture.md) · [Worker contract](docs/worker-contract.md) · [Troubleshooting](docs/payment-initiation.md#troubleshooting)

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

## Why workers return `workerResult`

A worker completes one job at a time. The process needs to retain results from several jobs. Using the same variable name for both can hide earlier results. This is **variable shadowing**.

### How a previous result can disappear

Suppose a process already has a transformation result and a validation job finishes next. This example reverses the usual payment task order to show that the problem can affect any key.

```json
{
  "workerOutputData": {
    "transformationResult": { "id": "PAY-000001" }
  }
}
```

If the worker returns a new one-entry object also called `workerOutputData`, the task-local variable hides the process variable of the same name while Zeebe evaluates the output mapping.

| FEEL source | Process target |
|---|---|
| `=workerOutputData.validationResult` | `workerOutputData.validationResult` |

The source now reads from the one-entry object. If the engine builds a fresh parent object from this mapping, the process can lose `transformationResult`. The resulting state looks like this.

```json
{
  "workerOutputData": {
    "validationResult": { "valid": true, "schemaType": "JSON" }
  }
}
```

### How the payment workflow preserves both results

The shared handler reads the task header `workerOutputKeyName`. With the value `validationResult`, it completes the job with this task-local response.

```json
{
  "workerResult": {
    "validationResult": { "valid": true, "schemaType": "JSON" }
  }
}
```

In Modeler, open **Validate → Outputs**. The [payment BPMN](examples/payment-initiatioon-flow/PAYMENT_INITIATION_PROCCESSOR_WORKFLOW.bpmn) reads from the separate response and targets the named property in process state.

| FEEL source | Process target |
|---|---|
| `=workerResult.validationResult` | `workerOutputData.validationResult` |

The intended process state contains both entries.

```json
{
  "workerOutputData": {
    "transformationResult": { "id": "PAY-000001" },
    "validationResult": { "valid": true, "schemaType": "JSON" }
  }
}
```

**Verify in Operate** after each task completes. Separate names prevent shadowing. Whether a nested target retains sibling entries also depends on the engine's output mapping mode. In the actual payment flow, check that `validationResult` survives transformation and that both entries survive notification. See the [complete mapping table](docs/payment-initiation.md#4-verify-the-result).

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

<a id="service-urls-and-endpoints"></a>

## Project URLs

Open these links on the machine running the local stack. Start StarterService separately for the console and Swagger UI.

| Tool | URL | What to check |
|---|---|---|
| Workflow console | [http://127.0.0.1:8080/start-service/](http://127.0.0.1:8080/start-service/) | Profiles, payload uploads and instance history |
| HTTP profiles | [http://127.0.0.1:8080/start-service/#http](http://127.0.0.1:8080/start-service/#http) | Direct starts and message subscriptions |
| Message definitions | [http://127.0.0.1:8080/start-service/#messages](http://127.0.0.1:8080/start-service/#messages) | Names, versions and payload samples |
| Swagger UI | [http://localhost:8080/start-service/swagger-ui/index.html](http://localhost:8080/start-service/swagger-ui/index.html) | Inspect and test StarterService APIs |
| Kafbat | [http://localhost:8085](http://localhost:8085) | Topics, records and consumer lag |
| Camunda Operate | [http://127.0.0.1:8088/operate](http://127.0.0.1:8088/operate) | Monitor workflows and incidents |
| Camunda Tasklist | [http://127.0.0.1:8088/tasklist](http://127.0.0.1:8088/tasklist) | Manage human tasks |
| Camunda Identity | [http://127.0.0.1:8088/identity](http://127.0.0.1:8088/identity) | Manage users and groups |
| Jaeger | [http://localhost:16686](http://localhost:16686) | Search and visualize traces |
| Kibana | [http://localhost:5601](http://localhost:5601) | Explore Elasticsearch data |
| Mailpit (optional) | [http://localhost:8025](http://localhost:8025) | Inspect captured mail after [starting the test sink](docs/payment-initiation.md) |

Fresh local Camunda installations use `demo` / `demo`. Existing volumes may retain different credentials. The local APIs are unprotected. Keep this setup on a trusted development machine.

### StarterService API routes

The base URL is `http://localhost:8080/start-service`. See [HTTP request examples](docs/http-profiles.md) for payloads.

| Method | Relative path | Purpose |
|---|---|---|
| POST | `/start` or `/start/file` | Manual JSON or multipart workflow start |
| POST | `/ingestion/{profile}` | Start a workflow through an active HTTP profile |
| POST | `/messages/{profile}` | Publish a start message or callback |
| GET | `/api/inbound/profiles` or `/api/inbound/http` | List Kafka or HTTP profiles |
| GET | `/api/inbound/messages` | List message definitions |

### Host endpoints

| Service | Endpoint | Protocol / purpose |
| --- | --- | --- |
| Camunda REST | `http://127.0.0.1:8088/v2` | HTTP REST API |
| Zeebe Gateway | `127.0.0.1:26500` | gRPC |
| Camunda management | `http://127.0.0.1:9600/actuator/health` | HTTP health check, if enabled |
| Elasticsearch | `http://localhost:9200` | HTTP REST API |
| Elasticsearch indices | `http://localhost:9200/_cat/indices?v` | Index diagnostics |
| OTel Collector | `localhost:4317` | OTLP/gRPC |
| OTel Collector | `http://localhost:4318` | OTLP/HTTP base URL |
| OTel traces | `http://localhost:4318/v1/traces` | OTLP/HTTP POST |
| Kafka | `localhost:9092` | Host bootstrap server |
| PostgreSQL | `jdbc:postgresql://localhost:5433/profiles` | StarterService configuration and history |
| Jaeger | `http://localhost:16686` | Trace search |

### Docker network endpoints

Use Compose service names and container ports. These endpoints are for containers on the same Compose network.

| Source service | Destination | Internal endpoint | Protocol |
| --- | --- | --- | --- |
| Kafbat | Kafka | `kafka:29092` | Kafka |
| Containerized applications | PostgreSQL | `profile-db:5432` | PostgreSQL |
| Camunda | Elasticsearch | `http://elasticsearch:9200` | HTTP |
| Jaeger | Elasticsearch | `http://elasticsearch:9200` | HTTP |
| Kibana | Elasticsearch | `http://elasticsearch:9200` | HTTP |
| Elasticsearch init | Elasticsearch | `http://elasticsearch:9200` | HTTP |
| OTel Collector | Jaeger | `jaeger:4317` | OTLP/gRPC |
| Future containerized StarterService / workers | Camunda REST | `http://camunda:8080/v2` | HTTP |
| Future containerized StarterService / workers | Zeebe Gateway | `camunda:26500` | gRPC |
| Future containerized applications | OTel Collector | `otel-collector:4317` | OTLP/gRPC |
| Future containerized applications | OTel Collector | `http://otel-collector:4318/v1/traces` | OTLP/HTTP |

The Java applications are not yet defined as Compose services. The future endpoints above describe how they would connect if containerized on the same network. Internal service communication does not require publishing ports to the host.

**Example:** Camunda REST uses port `8088` from macOS, but port `8080` from another container.

**Security:** Elasticsearch, Kibana, Jaeger and Collector ports are currently published without an explicit host IP (normally all host interfaces); this is suitable only for trusted local development. Camunda ports explicitly bind to `127.0.0.1`. See [Docker networking](docs/networking.md).

<a id="infrastructure-lifecycle"></a>

## Docker commands

Run individual commands from the repository root. Choose the section you need. Running every command would start the stack and then stop it.

```bash
# Validate configuration
docker compose -f Infrastructure/docker-compose.yml config

# Download images and start/reconcile everything
docker compose -f Infrastructure/docker-compose.yml pull
docker compose -f Infrastructure/docker-compose.yml up -d

```

### Start selected services

```bash
docker compose -f Infrastructure/docker-compose.yml up -d profile-db kafka kafbat
# Start just a subset (Compose may start dependencies too)
docker compose -f Infrastructure/docker-compose.yml up -d elasticsearch jaeger otel-collector
docker compose -f Infrastructure/docker-compose.yml up -d camunda

```

### Inspect status and logs

Use Ctrl+C to stop following logs. The containers keep running.

```bash
docker compose -f Infrastructure/docker-compose.yml logs --tail=100 camunda
docker compose -f Infrastructure/docker-compose.yml logs -f kafka profile-db
docker compose -f Infrastructure/docker-compose.yml ps -a
docker compose -f Infrastructure/docker-compose.yml logs -f
docker compose -f Infrastructure/docker-compose.yml logs -f camunda
docker compose -f Infrastructure/docker-compose.yml logs -f otel-collector

```

### Stop or restart and keep named volumes

```bash
docker compose -f Infrastructure/docker-compose.yml stop
docker compose -f Infrastructure/docker-compose.yml start
docker compose -f Infrastructure/docker-compose.yml restart camunda

# Remove Compose containers/networks, keep named volumes
docker compose -f Infrastructure/docker-compose.yml down
```

<details>
<summary>Destructive cleanup — remove local data</summary>

These commands delete project volumes, including PostgreSQL profiles and history, Kafka records, Camunda state and Elasticsearch indices. Choose one only if you intend to reset the environment.

```bash
# DANGEROUS: delete project-managed persistent data too
docker compose -f Infrastructure/docker-compose.yml down -v

# DANGEROUS: additionally remove images used by services
docker compose -f Infrastructure/docker-compose.yml down -v --rmi all --remove-orphans
```

</details>

See [Infrastructure and operations](docs/infrastructure.md) for troubleshooting.

## Run applications

The Java applications run on the host. Start the infrastructure first, then use a separate terminal for each application you need.

```bash
./gradlew :StarterService:bootRun
./gradlew :DataValidatorWorker:bootRun
./gradlew :DataTransformerWorker:bootRun
```

The mail worker can deliver real email. Follow the [SMTP setup](docs/payment-initiation.md) before starting it with `./gradlew :MailNotificationWorker:bootRun`.

### Gradle build commands

```bash
./gradlew --version
./gradlew projects
./gradlew clean test
./gradlew :StarterService:bootJar
./gradlew :StarterService:clean :StarterService:buildSnapshot
./gradlew :StarterService:clean :StarterService:buildRelease
./gradlew :StarterService:clean :StarterService:buildSnapshot :StarterService:buildRelease
```
