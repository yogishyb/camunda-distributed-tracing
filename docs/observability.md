# Observability and tracing

## Workflow instrumentation

The starter and three workers now use a shared OpenTelemetry SDK configuration. See [Distributed tracing implementation](distributed-tracing.md) for the actual workflow tracing and its verification steps.

## Standalone demo

`StarterService/src/main/java/com/yogish/camunda/starterservice/WebhookTracingDemo.java` is a standalone Java `main` that creates an OpenTelemetry SDK and manually builds a `deliver-webhook` span with children `validate-payload`, `send-http-request`, and `update-delivery-status`. Calls are simulated with sleeps; it does not yet call a real webhook endpoint or start a Camunda process.

The demo's OTLP HTTP exporter points at `http://localhost:4318/v1/traces`. Run it from your IDE on the Mac while the Collector is running. With this source code unchanged, running the demo inside a Docker container would require changing the endpoint to `http://otel-collector:4318/v1/traces`.

## Pipeline in the repository

The [Collector config](../Infrastructure/otel-collector-config.yml) defines OTLP gRPC (`:4317`) and HTTP (`:4318`) receivers, a batch processor, and these pipelines:

| Signal | Receivers | Processor | Exporters |
| --- | --- | --- | --- |
| Traces | OTLP | Batch | debug, OTLP → Jaeger |
| Logs | OTLP | Batch | debug |
| Metrics | OTLP | Batch | debug |

The direct Elasticsearch exporter uses `mapping.mode: otel`. The `otlp/jaeger` exporter targets `jaeger:4317` with plaintext gRPC inside the Compose network. Jaeger is configured with `SPAN_STORAGE_TYPE: elasticsearch` and `ES_SERVER_URLS: http://elasticsearch:9200`.

Traces are sent to Jaeger and the debug exporter. Jaeger stores its spans in Elasticsearch. An Elasticsearch exporter is defined but is not enabled in any pipeline. Logs and metrics are routed only to the debug exporter; the application SDK in this change exports traces only.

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

- Verify the implemented three-worker workflow against a running Camunda cluster and Jaeger.
- Extend tracing to future Kafka ingestion and explicit callback span links.
- Decide how to correlate long-running workflows and human tasks.
- Add production exporter, access control, retention and sampling configuration.

Keep sensitive payload values and credentials out of span attributes and process variables.
