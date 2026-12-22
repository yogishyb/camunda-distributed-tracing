# Camunda Distributed Tracing

Follow a payment from a Kafka record or HTTP upload through schema validation, JSON transformation and email delivery. Open the process instance in Operate to see **what ran**, then follow its spans in Jaeger to see **where time was spent**.

This Java 21 and Spring Boot project demonstrates how independently deployed Camunda 8 workers share business state and a trace across asynchronous job boundaries.

[▶ Watch Yogish’s project video on YouTube](https://youtu.be/kYmRfX9UjBQ)

[React quick start](#start-the-react-development-server) · [Project URLs](#project-urls) · [Docker commands](#docker-commands) · [Complete cleanup](#complete-docker-cleanup) · [Run applications](#run-applications) · [First run](#first-run) · [Payment walkthrough](docs/payment-initiation.md) · [Architecture](docs/architecture.md) · [Worker contract](docs/worker-contract.md) · [Troubleshooting](docs/payment-initiation.md#troubleshooting)

## Flow Gateway migration

```mermaid
flowchart LR
    Local[Local YAML / environment variables] --> Gateway[Flow Gateway]
    Kafka --> Gateway
    HTTP --> Gateway
    Gateway <-->|Profiles, instance history and Kafka failures| DB[(Gateway PostgreSQL)]
    Gateway --> Zeebe
    Zeebe --> Workers[Flow Workers]
    Starter[StarterService - retained] --> Zeebe
```

[Flow Gateway](FlowGateway/README.md) is the independent runtime intake module. Each application loads its own local Spring Boot configuration and environment overrides. [Flow Config](FlowConfig/README.md) is retained as an optional standalone server; no application requires it at startup. Gateway connection profiles, activation state, instance history and Kafka failure records remain in PostgreSQL. [StarterService](StarterService/README.md) remains available. Existing walkthroughs below still target StarterService. Use separate databases and avoid overlapping active Kafka routes. The shared FlowUI, initial Flow Studio editor and Flow Manager design/release-review foundation are available; actual deployment and production security remain pending. Within Gateway, Kafka, HTTP and profile uploads use a typed runtime profile resolver, a common internal message envelope and shared dispatch into the Camunda adapter. Definitively rejected retryable commands keep their offsets uncommitted; unknown Camunda outcomes transfer durably to PostgreSQL reconciliation before offset acknowledgement, and terminal rejections require a durable failure record. See the [Gateway delivery design](FlowGateway/docs/delivery-and-idempotency.md). The new Gateway UI exposes ingestion and failure history; Studio design-time views are separate.

| Module | Responsibility |
|---|---|
| [Flow Gateway](FlowGateway/README.md) | Kafka and HTTP intake, connection management and delivery monitoring |
| [Flow Studio](FlowStudio/README.md) | BPMN design-time editor, worker catalog and optional Manager-backed design library |
| [Flow Manager](FlowManager/README.md) | Immutable design revisions and release review (deployment execution pending) |
| [FlowUI](FlowUI/README.md) | Shared React frontend for Gateway and Studio with Axios and Vite |
| [Flow Config](FlowConfig/README.md) | Optional centralized Spring application properties (not used by the running components) |
| [StarterService](StarterService/README.md) | Retained legacy application |
| [Data Validator Worker](DataValidatorWorker/README.md) | Camunda schema validation jobs |
| [Data Transformer Worker](DataTransformerWorker/README.md) | Camunda transformation jobs |
| [Mail Notification Worker](MailNotificationWorker/README.md) | Camunda notification jobs |
| [Common Library](common-library/README.md) | Shared Java library, not a running service |

## Product roadmap

See the [consolidated product roadmap](docs/flow-platform-roadmap.md) for completed capabilities, current development priorities, tests and deferred enhancements. [Security requirements](docs/flow-platform-security-backlog.md) are mandatory before external exposure. The [SMTP circuit breaker design](MailNotificationWorker/docs/smtp-circuit-breaker.md) tracks mail resilience separately from security.

## Start the React development server

Use **one Vite server** for Gateway and Studio. Open either workspace in its own tab and edit React code without rebuilding Spring Boot.

### 1. Start FlowUI

Install Node.js 22.12+ and npm. From the repository root, run the following commands. You only need `npm ci` on first checkout or after the lockfile changes.

```bash
cd FlowUI
npm ci
npm run dev
```

Open the [workspace launcher](http://localhost:5173/) or use a direct link below. The launcher works with both backends stopped.

| Workspace | React development URL | Proxy target | Check the API through Vite |
|---|---|---|---|
| Flow Gateway | [Connections](http://localhost:5173/flow-gateway) | `http://127.0.0.1:8081` | [Kafka profiles](http://localhost:5173/flow-gateway/api/inbound/profiles) |
| Flow Studio | [BPMN editor](http://localhost:5173/flow-studio/ui/) | `http://127.0.0.1:8092` | [Worker catalog](http://localhost:5173/flow-studio/api/workers) |

### 2. Start the backend you need

Use JDK 21 and a separate terminal at the repository root for each service. With `-PwithFlowUi=false`, Gradle skips the frontend build. Open the UI on **port 5173** in this mode.

**Gateway** needs PostgreSQL. For connection management, start the database and then run Gateway. See the [Gateway startup guide](FlowGateway/README.md#run-locally) for existing volumes and the full Kafka and Camunda stack.

```bash
docker compose -f Infrastructure/docker-compose.yml up -d --wait profile-db
./gradlew :FlowGateway:bootRun -PwithFlowUi=false
```

**Studio** can render the BPMN editor in Vite without a backend. Start Studio for the worker catalog. It runs independently of Gateway, PostgreSQL, Kafka and Camunda.

```bash
./gradlew :FlowStudio:bootRun -PwithFlowUi=false
```

### How requests reach each backend

The [shared Axios client](FlowUI/src/core/api.ts) sends requests to the current origin. [Vite](FlowUI/vite.config.ts) serves Gateway at `/flow-gateway` and proxies `/flow-gateway/api` directly to Gateway’s matching servlet API path. It proxies `/flow-studio/api` to Studio on port 8092.

To use a different backend port, set `FLOW_GATEWAY_TARGET` or `FLOW_STUDIO_TARGET` before starting Vite. Use the origin only, without the servlet path. See the [development context map](FlowUI/src/core/devApps.ts) for defaults.

```bash
# Example from FlowUI when Gateway runs on port 8181
FLOW_GATEWAY_TARGET=http://127.0.0.1:8181 npm run dev
```

If the page opens but data is missing, try the API link in the table. Check that the corresponding backend is running and that the target port matches. From `FlowUI`, run `npm test` to check proxy routing with temporary backends and `npm run build` to type-check and bundle the frontend.

## Start Flow Gateway

To serve React directly from Spring Boot, install frontend dependencies with `npm --prefix FlowUI ci` from the repository root. Start PostgreSQL as described above, then run `./gradlew :FlowGateway:bootRunWithFlowUi`. Open [Flow Gateway](http://localhost:8081/flow-gateway/ui/). Fresh PostgreSQL volumes initialize both `profiles` and `flow_gateway`.

Use the **left sidebar** to move between screens. Collapse it to icons for more table space. The browser remembers this choice. On small screens, use the menu button to open the sidebar.

| Screen | What you can do |
|---|---|
| **Connections** | Search and filter Kafka and HTTP connections, create profiles, inspect configuration and change activation. Kafka listener status and actions apply to the receiving pod. |
| **Messages** | Create versioned message definitions and inspect sample JSON. |
| **Instances** | Select a connection to view its workflow instances. |
| **Monitoring** | Inspect the Kafka ingestion ledger, failures and delivery receipts. |

Under **Tools**, **Kafka Admin** opens Kafbat in a new tab. Configure the URL in [Gateway YAML](FlowGateway/src/main/resources/application-local.yml) or set `FLOW_GATEWAY_KAFKA_ADMIN_URL` and restart Gateway. The [legacy console](http://localhost:5173/flow-gateway/legacy/) remains available through Vite for payload uploads. The [UI redesign plan](docs/flow-gateway-ui-plan.md) tracks parity follow-up.

## Start Flow Studio

To serve the editor directly from Spring Boot, run `npm --prefix FlowUI ci` once from the repository root, then `./gradlew :FlowStudio:bootRunWithFlowUi`. Open [Flow Studio](http://localhost:8092/flow-studio/ui/) with the trailing slash. See the [Studio startup guide](FlowStudio/README.md) for BPMN import, export and worker catalog checks.

In IntelliJ IDEA, reload the Gradle project and select **FlowGateway** or **FlowStudio** → **Tasks** → **application** → **bootRunWithFlowUi**. If the same service is already running in backend-only mode, stop it before switching modes to free its port.

## Why this project exists

**The problem.** A payment arrives through Kafka and the starter successfully creates a Camunda process instance. Minutes later, the customer still has no confirmation email. Did validation fail, is a job waiting for a worker, or did the SMTP call time out?

Each worker runs independently and can pick up a job long after the original request ends. The original HTTP or Kafka trace context does not automatically follow the job into another JVM. Without a shared identifier, developers have to match logs and timestamps across services.

### What this project solves

- **Find the right instance.** Start from a connection profile, browse its workflow instances and open the relevant instance in Operate to inspect the current BPMN step, variables and incidents.
- **Follow work across services.** StarterService saves the OpenTelemetry trace context in `workflowContext.traceContext`. The shared Java job handler restores it on each activation, so independently deployed workers can contribute spans to the same trace.
- **Narrow down delays and failures.** Open Jaeger from the instance row. Compare the start, validation, transformation and notification spans. For example, a short validation span followed by a long gap before transformation tells you where to investigate next.

### What it does not solve

- **A gap between spans does not explain itself.** It could reflect a BPMN wait, a retry delay or an unavailable worker. Use Operate and broker or worker metrics to investigate. The trace does not instrument every internal Zeebe operation.
- **Tracing does not guarantee exactly-once delivery.** A Kafka record can be replayed after Zeebe accepts a start, and a retried job can repeat an external action such as sending an email. Applications still need idempotency controls.
- **A trace is not a permanent audit record.** Sampling, export failures and retention can leave gaps. The local stack also assumes a trusted development environment. Production deployments need their own access controls, data protection and retention policies.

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

Open these links on the machine running the local stack. The StarterService walkthrough uses port 8080. Flow Gateway uses port 8081.

| Tool | URL | What to check |
|---|---|---|
| React workspace launcher | [http://localhost:5173/](http://localhost:5173/) | [Gateway](http://localhost:5173/flow-gateway) and [Studio](http://localhost:5173/flow-studio/ui/) through Vite |
| Flow Gateway | [http://localhost:8081/flow-gateway/ui/](http://localhost:8081/flow-gateway/ui/) | Spring Boot with the UI included |
| Flow Studio | [http://localhost:8092/flow-studio/ui/](http://localhost:8092/flow-studio/ui/) | Spring Boot with the BPMN editor included |
| StarterService console | [http://127.0.0.1:8080/start-service/](http://127.0.0.1:8080/start-service/) | Profiles, payload uploads and instance history |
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

### Complete Docker cleanup

Run from the repository root. Stop the Spring Boot applications first so the workers and Kafka listeners disconnect. The commands below use the default Compose project name `camunda-distributed-tracing`. If you used a custom project name, use the same `-p` option and label value throughout.

> [!WARNING]
> Back up any data you need before deleting volumes. A reset removes PostgreSQL profiles and history, Kafka records and offsets, Camunda state, and Elasticsearch indices including Jaeger traces.

#### 1. Inspect project resources

```bash
docker compose -f Infrastructure/docker-compose.yml ps -a
docker network ls --filter label=com.docker.compose.project=camunda-distributed-tracing
docker volume ls --filter label=com.docker.compose.project=camunda-distributed-tracing
docker system df
```

#### 2. Choose one project cleanup command

| Goal | What gets removed |
|---|---|
| Keep data | Service containers, orphan containers and the Compose network |
| Reset data | All of the above plus project volumes |
| Full reset | All of the above plus service images Docker can remove |

**Keep data** for the next startup.

```bash
docker compose -f Infrastructure/docker-compose.yml down --remove-orphans
```

**Reset data** and keep downloaded images.

```bash
docker compose -f Infrastructure/docker-compose.yml down -v --remove-orphans
```

**Full reset** including service images.

```bash
docker compose -f Infrastructure/docker-compose.yml down -v --rmi all --remove-orphans
```

Compose removes its default network automatically. This project declares four named volumes (`profile-db-data`, `profile-kafka-data`, `camunda-data` and `elasticsearch-data`). External networks and volumes are excluded from Compose cleanup.

#### 3. Verify networks and volumes

Repeat the inspection commands above. After a full reset, the project lists should be empty. If a resource remains, check which containers use it before removing it by exact name. Replace the placeholders with names from the filtered lists.

```bash
docker network inspect NETWORK_NAME
docker ps -a --filter volume=VOLUME_NAME
docker volume inspect VOLUME_NAME
```

Only remove confirmed unused project resources.

```bash
docker network rm NETWORK_NAME
docker volume rm VOLUME_NAME
```

#### 4. Recreate the environment

```bash
docker compose -f Infrastructure/docker-compose.yml up -d
docker compose -f Infrastructure/docker-compose.yml ps -a
```

Restart StarterService to run Flyway. After deleting volumes, redeploy BPMN and DMN resources and recreate topics, definitions and profiles. Follow the [first run](#first-run) to verify the stack.

<details>
<summary>Optional machine-wide cleanup of unused Docker resources</summary>

**These commands affect every project on the selected Docker daemon.** Skip them for a project-only reset. Review each confirmation prompt. Removing stopped containers can make their volumes eligible for deletion.

```bash
# Inspect the active Docker context and disk usage
docker context show
docker system df -v

# Remove unused networks only
docker network prune

# Remove stopped containers, unused networks, unused images and build cache
docker system prune -a

# Delete all unused local volumes, including named volumes
docker volume prune -a
```

The last command can erase databases belonging to other stopped projects whose containers have been removed.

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
