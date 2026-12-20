# Camunda Distributed Tracing

A learning and portfolio project for **Camunda 8 orchestration**, **Spring Boot (Java 21)**, **Gradle multi-project builds**, and **distributed tracing with OpenTelemetry and Jaeger**.

## Kafka inbound profiles

[Create message definitions, activate Kafka listeners and start a workflow](docs/kafka-inbound.md). Start the Compose infrastructure before StarterService. Its local profile now needs PostgreSQL on port 5433 and migrates it with Flyway. Open the [workflow console](http://127.0.0.1:8080/start-service/) and [Kafbat](http://localhost:8085). The [Kafka sample](CamundaModeler/BPMN/kafka-intake.bpmn) maps the profile-named message to `MESSAGES_DATA`.

## Design discussion

- [Architecture, design rationale, trade-offs and implementation plan](design-discussion/README.md) — Mermaid diagrams on GitHub.
- [Visual HTML design document](design-discussion/index.html) — open locally in a browser; includes offline diagram previews and optional Mermaid rendering.

## Workflow contracts and test data

[Process variables and worker contract](docs/worker-contract.md) follows a Kafka claim from the start event through FEEL, DMN lookup and worker completion.

All message slots use `MESSAGES_DATA` for HTTP and Kafka. Redeploy the BPMN files and update any external FEEL and JSLT expressions together. Drain or migrate running instances before switching workers. Existing persisted variables are not renamed automatically.

See the [four-root variable contract](design-discussion/contract.md) and [request fixtures and expected results](examples/payment-processor/requests/README.md). Deploy the updated BPMN models with the new workers. Older flat-variable processes require their previous workers until migrated.

## Server-side message routing

[Workflow JSON structure and mapping examples](docs/Camunda_Workflow_JSON_Structure.md)

All StarterService starts send `connectionProfileInboundMessage` and `workflowContext`. The message map is keyed by definition name. Map it to `MESSAGES_DATA` at start and merge subsequent callbacks. Manual tests use the reserved `@manual` key. See the [ingestion contract](design-discussion/contract.md#ingestion-and-event-mappings). Redeploy changed BPMN before switching StarterService.

Use [HTTP profiles](docs/http-profiles.md) to configure direct starts and message subscriptions in the console. Send JSON or multipart business files to `POST /start-service/ingestion/{profile}` and correlation requests to `POST /start-service/messages/{profile}`. Activate the profile first. Manual `/start` and `/start/file` calls omit messageName and keep their workflow selection.

## Run the three-worker example

Start the infrastructure below and deploy [data-processing.bpmn](CamundaModeler/BPMN/data-processing.bpmn) once from Camunda Modeler to the local cluster. Run each command in its own terminal from the repository root.

```bash
./gradlew :DataValidatorWorker:bootRun
./gradlew :DataTransformerWorker:bootRun
./gradlew :MailNotificationWorker:bootRun
./gradlew :StarterService:bootRun
```

Deploy the example [payment schema registry DMN](CamundaModeler/DMN/payment-schema-registry.dmn) from Camunda Modeler. See the [payment processor guide](examples/payment-processor/README.md) for configuring your own DMN table and test payloads.

### Start from a business file

In Swagger, use `POST /start-service/start/file`. Upload only the business JSON in `payloadFile` (UTF-8, up to 256 KiB). Enter `attributes` as a JSON object in the text field. It replaces the old clientCode and schemaId form fields. Use `{}` when no metadata is needed. Invalid JSON, duplicate keys, blank keys and more than 64 top-level keys return HTTP 400. The text field accepts up to 65,536 characters.

Deploy [claim-validation.bpmn](CamundaModeler/BPMN/claim-validation.bpmn) and [claim-schema-registry.dmn](CamundaModeler/DMN/claim-schema-registry.dmn). Upload [claim.json](examples/payment-processor/claim.json), which contains only the claim. The file in the requests directory is the complete request for the separate JSON endpoint.

```bash
curl -fS http://localhost:8080/start-service/start/file \
  -F workflowName=CLAIM_VALIDATION_WF -F workflowVersion=LATEST \
  -F 'attributes={}' \
  -F 'payloadFile=@examples/payment-processor/claim.json;type=application/json'
```

In Operate, inspect `MESSAGES_DATA.CLAIM_RECEIVED_MESSAGE`. The payload is the original file text. The claim payload supplies both lookup values. The DMN receives tenantId as a string and revision as a number. Use numeric `2`, without quotes.

For payments, use the same endpoint with the payment lookup fields.

```bash
curl -fS http://localhost:8080/start-service/start/file \
  -F workflowName=data-processing -F workflowVersion=LATEST \
  -F 'attributes={"clientCode":"CLIENT-A","schemaId":"PAYMENT-V1"}' \
  -F 'payloadFile=@examples/payment-processor/valid-payment.json;type=application/json'
```

StarterService separates multipart HTTP handling (`InstanceController`), the application contract (`InstanceService`), and Camunda process creation (`CamundaInstanceService`). Use the BPMN process ID for `workflowName`. Omit the version for latest or supply a positive integer. The response includes the instance key as `instanceId` and the resolved version. Check progress in Operate.

| Module | Default worker.job-type | Behavior |
|---|---|---|
| DataValidatorWorker | data-validator | Evaluates the DMN registry and validates JSON against the registered schema |
| DataTransformerWorker | data-transformer | Applies inline JSLT to payload and returns transformedPayload |
| MailNotificationWorker | mail-notification | Logs the instance key and returns status SIMULATED. No email is sent. |

All four applications default to the `local` Spring profile in `application.yml`. Each application has its own `application-local.yml` with local Camunda addresses and, for workers, its job type. Use `SPRING_PROFILES_ACTIVE` to select another profile and supply its required configuration. Override `WORKER_JOB_TYPE` per application and match the corresponding BPMN task type. The shared client uses gRPC at localhost:26500 and REST at localhost:8088. Override with `CAMUNDA_CLIENT_GRPC_ADDRESS` and `CAMUNDA_CLIENT_REST_ADDRESS` (include the URL scheme). This example assumes an unprotected local cluster. Transient worker exceptions consume one retry with a five-second backoff. Permanent validation failures create an incident immediately with zero retries.

## Quick start (macOS)

Requirements: Docker Desktop with Compose, JDK 21, and Git. **No global Gradle installation is needed**: use `./gradlew`.

```bash
git clone -b develop https://github.com/yogishyb/camunda-distributed-tracing.git
cd camunda-distributed-tracing

# Review the Compose configuration and startup dependencies
docker compose -f Infrastructure/docker-compose.yml config

# Start Elasticsearch, its initialization job, Kibana,
# OpenTelemetry Collector, Jaeger, and Camunda 8
docker compose -f Infrastructure/docker-compose.yml up -d

# One-shot elasticsearch-init should exit successfully
docker compose -f Infrastructure/docker-compose.yml ps -a
docker compose -f Infrastructure/docker-compose.yml logs --tail=100 camunda

# Build and start the Spring Boot module
./gradlew :StarterService:bootRun
```

The existing Compose project is named `camunda-distributed-tracing`. Camunda and Elasticsearch can take time to initialize; `depends_on` alone does not mean Camunda is ready. On a new Docker Desktop installation, allow sufficient RAM for Elasticsearch, Camunda and Kibana. If any container exits, inspect its logs.

### Infrastructure lifecycle

All commands below run **from the repository root**.

```bash
# Validate configuration
docker compose -f Infrastructure/docker-compose.yml config

# Download images and start/reconcile everything
docker compose -f Infrastructure/docker-compose.yml pull
docker compose -f Infrastructure/docker-compose.yml up -d

# Start just a subset (Compose may start dependencies too)
docker compose -f Infrastructure/docker-compose.yml up -d elasticsearch jaeger otel-collector
docker compose -f Infrastructure/docker-compose.yml up -d camunda

# Inspect state and logs
docker compose -f Infrastructure/docker-compose.yml ps -a
docker compose -f Infrastructure/docker-compose.yml logs -f
docker compose -f Infrastructure/docker-compose.yml logs -f camunda
docker compose -f Infrastructure/docker-compose.yml logs -f otel-collector

# Stop and restart while keeping data
docker compose -f Infrastructure/docker-compose.yml stop
docker compose -f Infrastructure/docker-compose.yml start
docker compose -f Infrastructure/docker-compose.yml restart camunda

# Remove Compose containers/networks, keep named volumes
docker compose -f Infrastructure/docker-compose.yml down

# DANGEROUS: delete project-managed persistent data too
docker compose -f Infrastructure/docker-compose.yml down -v

# DANGEROUS: additionally remove images used by services
docker compose -f Infrastructure/docker-compose.yml down -v --rmi all --remove-orphans
```

**Do not run `down -v` casually**: it deletes the project's `elasticsearch-data` and `camunda-data` volumes, including locally persisted traces/indices and workflow data. `docker system prune` affects resources beyond this project; prefer Compose-scoped cleanup. For more detail see [Infrastructure and operations](docs/infrastructure.md).

## Service URLs and endpoints

### 1. Browser UI URLs (macOS host)

| UI | URL | Purpose |
| --- | --- | --- |
| Camunda Operate | [http://127.0.0.1:8088/operate](http://127.0.0.1:8088/operate) | Monitor workflows and incidents |
| Camunda Tasklist | [http://127.0.0.1:8088/tasklist](http://127.0.0.1:8088/tasklist) | Manage human tasks |
| Camunda Identity | [http://127.0.0.1:8088/identity](http://127.0.0.1:8088/identity) | Manage Users/Auth/Grous|
| Jaeger | [http://localhost:16686](http://localhost:16686) | Search and visualize traces |
| Kibana | [http://localhost:5601](http://localhost:5601) | Explore Elasticsearch data |

- Kafka UI — http://localhost:8085

Camunda initializes a local development administrator (`demo` / `demo`) on fresh startup. REST and gRPC APIs are explicitly unprotected for local development. These settings and UI routes have not been runtime-tested. Existing persisted users may retain their original credentials. Never use these demo credentials in production.

### 2. Application and API endpoints (macOS host)

Use these when running Java applications or diagnostic commands directly on your Mac.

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


- Kafka — localhost:9092
- Jaeger — http://localhost:16686


### 3. Service-to-service endpoints (internal Docker network)

Use Compose service names and **container ports**, not host-published ports or localhost. These endpoints are for containers on the same Compose network.

| Source service | Destination | Internal endpoint | Protocol |
| --- | --- | --- | --- |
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

### Gradle multi-module build

The root build.gradle configures Java 21, dependencies, tests and packaging. The four applications use executable Boot JARs and depend on the plain Java JAR from `:common-library`. Snapshot copies go to `build/libs/snapshots/` within each application.

```bash
./gradlew --version
./gradlew projects
./gradlew :StarterService:bootRun
./gradlew :StarterService:bootJar

# Custom packaging tasks registered for Boot application modules
./gradlew :StarterService:clean :StarterService:buildSnapshot
./gradlew :StarterService:clean :StarterService:buildRelease
./gradlew :StarterService:clean :StarterService:buildSnapshot :StarterService:buildRelease

# Confirm Boot JAR layout and launcher manifest
jar tf StarterService/build/libs/StarterService-1.0.0.jar | grep 'BOOT-INF/'
unzip -p StarterService/build/libs/StarterService-1.0.0.jar META-INF/MANIFEST.MF
```

These custom `buildSnapshot` and `buildRelease` tasks **package** applications but do **not** run tests; use `./gradlew test` separately. `buildRelease` does not remove previously built snapshot JARs; use `clean` to distinguish fresh outputs. See [Gradle guide](docs/gradle.md).

### Distributed tracing

All four applications now use the common library's OpenTelemetry SDK and send OTLP/HTTP spans to the local Collector. The starter injects W3C trace context into the reserved `workflowContext` process variable. Each worker restores that context before running its business logic.

```text
StarterService + three worker applications
     | OTLP/HTTP: localhost:4318/v1/traces
     v
OpenTelemetry Collector
     |-----> debug exporter
     |-----> Jaeger OTLP ingestion
                     |
                     v
                Elasticsearch (Jaeger storage)
                     ^
                     |
                 Jaeger Query UI
```

Add `-i` to the start request above to see the `X-Trace-Id` response header. Use that ID in Jaeger to find the workflow spans. See the [distributed tracing implementation guide](docs/distributed-tracing.md) for the context contract, lifecycle, failure behavior, and local verification steps.

The standalone `WebhookTracingDemo` remains available for experimenting with manual spans independently of the workflow.

## Detailed documentation

- [Infrastructure and operations](docs/infrastructure.md) — start order, health, persistence, logs, cleanup, troubleshooting.
- [Networking and IP addressing](docs/networking.md) — `localhost`, `127.0.0.1`, `127.0.0.2`, `0.0.0.0`, Docker DNS, ports, troubleshooting.
- [Observability and tracing](docs/observability.md) — collector pipelines, Jaeger, Elasticsearch, testing.
- [Distributed tracing implementation](docs/distributed-tracing.md) — shared packages, W3C propagation, review and verification guide.
- [Gradle multi-module project](docs/gradle.md) — wrapper, project layout, Boot JAR packaging, snapshot vs release.

## Roadmap

1. Establish a healthy local Camunda 8 Orchestration Cluster and validate the matching client protocol and authentication.
2. Model a real BPMN use case and deploy it through `StarterService`.
3. Extend the three-worker example to five workers.
4. Add Kafka callback correlation and trace links for external callbacks.
5. Verify span correlations and failure/retry/incident behavior in Jaeger and Camunda.



   http://localhost:8080/start-service/swagger-ui/index.html

## Stop and restart the local stack

```bash
docker compose -f Infrastructure/docker-compose.yml stop
docker compose -f Infrastructure/docker-compose.yml start
```

## Workflow state transformation

See the [design history, interview walkthrough and Modeler setup](docs/transformer.md). The payment-events workflow combines three messages and the validator result. [Sample JSLT and test data](examples/transformer) also cover an external validation callback.

## Inline payment mapping

In processes/data-processing.bpmn select Transform. Leave Inputs empty. JSLT reads the four workflow namespaces directly. The sample parses `.MESSAGES_DATA.paymentReceived.payload` when it is a JSON string.

Set all three static task headers together. For example:

- `mappingName` = `payment-to-notification`
- `mappingVersion` = `2`
- `mappingExpression` = the inline JSLT in the BPMN (enter raw JSLT in Modeler)

The deployed expression determines behavior. Increment the version when changing it.
Name and version identify the mapping for diagnostics. There is no registry or
uniqueness enforcement yet. Only deploy trusted expressions. Imports are disabled.
All three mapping headers are required.

The output mapping saves the result under `workerOutputData.transformation.transformedPayload`.
Notify reads its notification field. Compare examples/payment-processor/requests/start.json
with DataTransformerWorker/src/test/resources/notification-target.json using
`./gradlew :DataTransformerWorker:test`.

For a future designer, store versioned source and target message definitions with
schemas and sample values. Pin both revisions in each mapping record. Resolve
the exact mapping by tenant, name and version when the inline expression is absent.
Keep inline expressions for existing deployments and use the same evaluator for preview.




process vars                             workerResult
workerOutputData.validationResult <= workerOutputData.validationResult
this will override workerOutputData because f variabke shadowing any workerOutputdata.<any>

ex
workerOutputData:{
  transformationResult:{}
}
will become 

workerOutputData:{
   validationResult:{}
}

so  we return worker reuskt under 'workerResult' with below output mappings

workerOutputData.validationResult <= workerResult.validationResult

prpocess variables becomes

workerOutputData:{
  transformationResult:{}
  validationResult:{}
 
}