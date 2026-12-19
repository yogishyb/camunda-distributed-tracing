## Observability Stack

The observability stack uses OpenTelemetry, Jaeger, Elasticsearch
and Kibana for distributed tracing and telemetry storage.

### Service URLs

| Service | URL | Purpose |
|---|---|---|
| Jaeger UI | [http://localhost:16686](http://localhost:16686) | Distributed tracing and span visualization |
| Kibana | [http://localhost:5601](http://localhost:5601) | Elasticsearch data exploration |
| Elasticsearch | [http://localhost:9200](http://localhost:9200) | Persistent telemetry storage |
| Elasticsearch Indices | [http://localhost:9200/_cat/indices?v](http://localhost:9200/_cat/indices?v) | List available indices |

### OpenTelemetry Endpoints

| Protocol | Endpoint |
|---|---|
| OTLP gRPC | `http://localhost:4317` |
| OTLP HTTP | `http://localhost:4318` |
| OTLP HTTP Traces | `http://localhost:4318/v1/traces` |

### Internal Docker Network Endpoints

| Service | Endpoint |
|---|---|
| Elasticsearch | `http://elasticsearch:9200` |
| Jaeger OTLP gRPC | `jaeger:4317` |
| Jaeger OTLP HTTP | `http://jaeger:4318` |
| OpenTelemetry Collector gRPC | `otel-collector:4317` |
| OpenTelemetry Collector HTTP | `http://otel-collector:4318` |

### Start the Observability Stack

```bash
docker compose up -d
```

### Stop the Observability Stack

```bash
docker compose down
```

### View Service Logs

```bash
docker compose logs -f
```





verify whether jar is normal java plain jar or spring boot jar/fatjar

jar tf StarterService/build/libs/StarterService-1.0.0.jar 
