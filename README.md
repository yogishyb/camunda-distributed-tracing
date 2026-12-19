# Camunda Distributed Tracing

A learning and portfolio project for **Camunda 8 orchestration**, **Spring Boot (Java 21)**, **Gradle multi-project builds**, and **distributed tracing with OpenTelemetry and Jaeger**.

> **Current state:** The repository contains one Spring Boot application (`StarterService`), a standalone manual-span demo (`WebhookTracingDemo`), and Docker Compose infrastructure. Five Camunda job workers, BPMN models, and end-to-end workflow trace propagation are **planned**, not implemented yet.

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

### Local service URLs

These are URLs on the **macOS host**, assuming the ports in the committed Compose file are free. An HTTP response such as 401/403 may be an authentication/configuration issue, not a networking problem.

| Service | URL / endpoint | Notes |
| --- | --- | --- |
| Camunda 8 UI | [http://127.0.0.1:8088](http://127.0.0.1:8088) | The REST/UI container port 8080 is published as host port 8088. Individual UI routes and login depend on Camunda configuration. |
| Camunda REST | [http://127.0.0.1:8088/v2](http://127.0.0.1:8088/v2) | May require authentication. |
| Zeebe gRPC | `127.0.0.1:26500` | For locally running Camunda clients. Not an HTTP browser URL. |
| Camunda management | [http://127.0.0.1:9600/actuator/health](http://127.0.0.1:9600/actuator/health) | Availability depends on container management configuration. |
| Jaeger UI | [http://localhost:16686](http://localhost:16686) | Search traces and inspect spans. |
| Kibana | [http://localhost:5601](http://localhost:5601) | Browse Elasticsearch data. |
| Elasticsearch | [http://localhost:9200](http://localhost:9200) | Unauthenticated **local-development** setup in current Compose. |
| Elasticsearch indices | [http://localhost:9200/_cat/indices?v](http://localhost:9200/_cat/indices?v) | List indices. |
| OTel Collector OTLP/gRPC | `localhost:4317` | Use an OTLP client (not a browser). |
| OTel Collector OTLP/HTTP | `http://localhost:4318/v1/traces` | POST OTLP-compatible trace data. |

**Security:** Elasticsearch, Kibana, Jaeger and Collector ports are currently published without an explicit host IP (normally all host interfaces); this is suitable only for trusted local development. Camunda ports explicitly bind to `127.0.0.1`. See [Docker networking](docs/networking.md).

### Gradle multi-module build

`settings.gradle` includes only `StarterService` today. The root build applies shared Java 21/toolchain, Maven Central, and JUnit configuration. The module applies the Spring Boot plugin and generates **executable Boot JARs**.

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

### Telemetry flow as currently configured

```text
StarterService (manual demo: WebhookTracingDemo)
     | OTLP/HTTP: localhost:4318/v1/traces
     v
OpenTelemetry Collector
     |-----> Elasticsearch (OTel-format traces, logs, metrics)
     |-----> Jaeger OTLP ingestion
                     |
                     v
                Elasticsearch (Jaeger storage format)
                     ^
                     |
                 Jaeger Query UI
```

**Important:** The checked-in collector config currently exports traces to **both** Elasticsearch and Jaeger, so data is stored in two formats. Jaeger does **not** automatically read the Collector Elasticsearch export's indices; it uses its own storage schema. The standalone demo creates simulated webhook spans; it is not yet a multi-service Camunda process.

To run the standalone demo, launch `com.yogish.camunda.starterservice.WebhookTracingDemo` from your IDE with the infrastructure running. The source hard-codes `http://localhost:4318/v1/traces`, which is appropriate when Java runs directly on the Mac (but not unmodified inside a container). See [Observability](docs/observability.md).

## Detailed documentation

- [Infrastructure and operations](docs/infrastructure.md) — start order, health, persistence, logs, cleanup, troubleshooting.
- [Networking and IP addressing](docs/networking.md) — `localhost`, `127.0.0.1`, `127.0.0.2`, `0.0.0.0`, Docker DNS, ports, troubleshooting.
- [Observability and tracing](docs/observability.md) — actual collector pipelines, Jaeger, Elasticsearch, testing.
- [Gradle multi-module project](docs/gradle.md) — wrapper, project layout, Boot JAR packaging, snapshot vs release.

## Roadmap

1. Establish a healthy local Camunda 8 Orchestration Cluster and validate the matching client protocol and authentication.
2. Model a real BPMN use case and deploy it through `StarterService`.
3. Add five independently deployable Spring Boot job workers.
4. Propagate trace context across workflow/process variables with clear trust boundaries.
5. Verify span correlations and failure/retry/incident behavior in Jaeger and Camunda.
