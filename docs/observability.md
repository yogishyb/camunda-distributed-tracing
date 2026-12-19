# Observability and tracing

## What is already implemented

`StarterService/src/main/java/com/yogish/camunda/starterservice/WebhookTracingDemo.java` is a standalone Java `main` that creates an OpenTelemetry SDK and manually builds a `deliver-webhook` span with children `validate-payload`, `send-http-request`, and `update-delivery-status`. Calls are simulated with sleeps; it does not yet call a real webhook endpoint or start a Camunda process.

The demo's OTLP HTTP exporter points at `http://localhost:4318/v1/traces`. Run it from your IDE on the Mac while the Collector is running. With this source code unchanged, running the demo inside a Docker container would require changing the endpoint to `http://otel-collector:4318/v1/traces`.

## Pipeline in the repository

The [Collector config](../Infrastructure/otel-collector-config.yml) defines OTLP gRPC (`:4317`) and HTTP (`:4318`) receivers, a batch processor, and these pipelines:

| Signal | Receivers | Processor | Exporters |
| --- | --- | --- | --- |
| Traces | OTLP | Batch | Elasticsearch, debug, OTLP → Jaeger |
| Logs | OTLP | Batch | Elasticsearch, debug |
| Metrics | OTLP | Batch | Elasticsearch, debug |

The direct Elasticsearch exporter uses `mapping.mode: otel`. The `otlp/jaeger` exporter targets `jaeger:4317` with plaintext gRPC inside the Compose network. Jaeger is configured with `SPAN_STORAGE_TYPE: elasticsearch` and `ES_SERVER_URLS: http://elasticsearch:9200`.

**The same trace is currently exported twice:** directly from Collector to Elasticsearch in OTel format, and through Jaeger, which writes its own Jaeger-format indices to Elasticsearch. Jaeger Query uses its own indices; it cannot automatically query the Collector's OTel-formatted indices. This duplication is the **current configuration**, not the preferred long-term architecture. For a single trace storage path, remove `elasticsearch` from the **traces** exporters (but leave it for logs/metrics), so only Jaeger writes trace documents. Do this deliberately after validating the dashboards and desired query flows.

The `Infrastructure/init-elasticsearch.sh` script creates an index template for `traces-generic-*` (single shard, zero replicas), then exits. This is a one-time Compose initialization task; a successful exited status is expected.

## Verify

```bash
docker compose -f Infrastructure/docker-compose.yml ps -a
docker compose -f Infrastructure/docker-compose.yml logs -f otel-collector
docker compose -f Infrastructure/docker-compose.yml logs -f jaeger
curl -fsS 'http://localhost:9200/_cat/indices?v'
```

Open [Jaeger](http://localhost:16686), choose service `webhook-service`, and search for traces **after** running `WebhookTracingDemo`. The Java source sets the resource attribute `service.name=webhook-service`, and includes attributes like `delivery.id` and `event.id`. If the service is missing, inspect Collector exporter errors and Jaeger's Elasticsearch connectivity.

## What remains to build

- Instrument actual Spring Boot HTTP handling, rather than only a standalone `main`.
- Introduce a BPMN process in Camunda 8 and five independently running job workers.
- Store/restore W3C trace context appropriately at asynchronous workflow boundaries (e.g. process variables) to relate worker spans.
- Show relationships between process instance IDs, job IDs, business identifiers, and trace IDs.
- Add error/retry and incident scenarios with correlated traces.

Keep sensitive payload values and credentials out of span attributes and process variables.
