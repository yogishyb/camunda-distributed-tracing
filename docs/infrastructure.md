# Infrastructure setup and operations

All examples use the **existing** [`Infrastructure/docker-compose.yml`](../Infrastructure/docker-compose.yml), with Compose project name `camunda-distributed-tracing`. Run commands at the repository root. No Kubernetes cluster is needed.

## Services in the committed Compose file

| Compose service | Image | Role | Host-published ports |
| --- | --- | --- | --- |
| `profile-db` | `postgres:16-alpine` | Profiles, definitions and instance associations | `127.0.0.1:5433:5432` |
| `kafka` | `confluentinc/cp-kafka:7.9.0` | Single broker with KRaft | `127.0.0.1:9092:9092` |
| `kafbat` | `ghcr.io/kafbat/kafka-ui:v1.2.0` | Kafka administration | `127.0.0.1:8085:8080` |
| `elasticsearch` | `docker.elastic.co/elasticsearch/elasticsearch:8.17.0` | Single-node persistent storage | `9200:9200` |
| `elasticsearch-init` | `curlimages/curl:8.12.1` | One-shot index-template initialization | None |
| `kibana` | `docker.elastic.co/kibana/kibana:8.17.0` | Elasticsearch UI | `5601:5601` |
| `otel-collector` | `otel/opentelemetry-collector-contrib:0.120.0` | OTLP receive, batch, export | `4317:4317`, `4318:4318` |
| `jaeger` | `jaegertracing/all-in-one:1.76.0` | OTLP trace ingestion, query/UI | `16686:16686` |
| `camunda` | `camunda/camunda:8.10.0` | Camunda 8 orchestration | `127.0.0.1:26500:26500`, `127.0.0.1:8088:8080`, `127.0.0.1:9600:9600` |

These are pinned *as currently committed*, not recommendations for production. The images' compatibility and Camunda authentication/setup should be checked against their respective documentation. The repository does not yet contain a full Camunda client/workflow integration test.

## Startup

```bash
docker info
docker compose version
docker compose -f Infrastructure/docker-compose.yml config
docker compose -f Infrastructure/docker-compose.yml pull
docker compose -f Infrastructure/docker-compose.yml up -d
docker compose -f Infrastructure/docker-compose.yml ps -a
```

Elasticsearch has a Docker healthcheck. `elasticsearch-init` waits for that healthcheck and creates an index template, then **exits successfully** (this is expected). Kibana and the Collector depend on its success. Jaeger and Camunda declare Elasticsearch as a dependency but do not currently wait for Elasticsearch healthy status; check readiness in logs.

```bash
docker compose -f Infrastructure/docker-compose.yml logs --tail=100 elasticsearch
docker compose -f Infrastructure/docker-compose.yml logs --tail=100 elasticsearch-init
docker compose -f Infrastructure/docker-compose.yml logs --tail=100 jaeger
docker compose -f Infrastructure/docker-compose.yml logs --tail=100 camunda
curl -fsS http://127.0.0.1:9200/_cluster/health
curl -fsS http://127.0.0.1:9200/_cat/indices?v
```

A service listed as running is not necessarily application-ready. For example, Camunda endpoints may still be starting or require authentication. Start by inspecting `docker compose ... logs -f camunda`, `docker compose ... ps -a`, and the actual HTTP status.

## Start or restart specific services

```bash
docker compose -f Infrastructure/docker-compose.yml up -d camunda
docker compose -f Infrastructure/docker-compose.yml restart camunda
docker compose -f Infrastructure/docker-compose.yml logs -f camunda
docker compose -f Infrastructure/docker-compose.yml up -d elasticsearch otel-collector jaeger
```

## Stop and cleanup

```bash
# Stop without deleting containers or volumes
docker compose -f Infrastructure/docker-compose.yml stop

# Start the already-created services
docker compose -f Infrastructure/docker-compose.yml start

# Remove Compose containers and networks, retain named volumes
docker compose -f Infrastructure/docker-compose.yml down

# DESTRUCTIVE: delete project volumes including Elasticsearch and Camunda data
docker compose -f Infrastructure/docker-compose.yml down -v

# DESTRUCTIVE: delete volumes, service images, orphaned project containers
docker compose -f Infrastructure/docker-compose.yml down -v --rmi all --remove-orphans
```

The two named volumes are `elasticsearch-data` (Elasticsearch) and `camunda-data` (Camunda). Shared Elasticsearch is used by Jaeger and Camunda; deleting it loses related persisted indices. Avoid the **system-wide** `docker system prune -a --volumes` unless you intentionally want to affect other projects too. Docker Desktop's disk image can remain large even when Docker reports freed resources.

## Common troubleshooting

**Port occupied**

```bash
lsof -nP -iTCP:8088 -sTCP:LISTEN
lsof -nP -iTCP:9200 -sTCP:LISTEN
docker compose -f Infrastructure/docker-compose.yml ps
```

**Container exiting**

```bash
docker compose -f Infrastructure/docker-compose.yml ps -a
docker compose -f Infrastructure/docker-compose.yml logs --tail=200 camunda
docker compose -f Infrastructure/docker-compose.yml logs --tail=200 otel-collector
```

**OTLP connectivity**: The Collector listens on container `0.0.0.0:4317` (gRPC) and `0.0.0.0:4318` (HTTP), which Compose publishes to the host. If Java runs on your Mac, use `localhost:4318` for the manual demo. If Java runs in another Compose container, use `otel-collector:4318`.

**If `/identity/` returns 404**, open [Camunda Admin](http://127.0.0.1:8088/admin/) to manage users and groups. The Camunda 8.10.0 image in this project serves the UI at `/admin/`.

**If all Camunda pages fail**, check the container status and logs using the commands above. Compose publishes container port 8080 only at `127.0.0.1:8088`.

**Elasticsearch/Jaeger failures**: Check Elasticsearch health, disk space, and memory. The Compose Elasticsearch security setting is `xpack.security.enabled=false`, suitable only for isolated local development.

## Security and exposure

Ports written as `"9200:9200"`, `"5601:5601"`, `"4317:4317"`, `"4318:4318"`, and `"16686:16686"` have no explicit host bind IP and usually publish on all interfaces. For localhost-only experiments, consider changing them to `"127.0.0.1:HOST:CONTAINER"`. Do not expose unauthenticated Elasticsearch publicly. See [networking](networking.md).

## Automated Camunda administrator

Compose initializes the user `demo` with password `demo` and assigns the default admin role. Basic UI authentication is enabled; API authentication and authorization checks are disabled for isolated local development. Do not use this configuration in production.

Apply changes with `docker compose -f Infrastructure/docker-compose.yml up -d camunda`. Existing persisted identity data may affect initialization; inspect logs if the user is not created. Do not delete shared Elasticsearch or Camunda volumes merely to reset a login.

See the [local Camunda settings](../Infrastructure/docker-compose.yml) for the pinned image and authentication configuration.
