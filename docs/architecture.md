# Runtime architecture

[README](../README.md) · [Payment workflow](payment-initiation.md) · [Profile history](kafka-inbound.md#profile-history-and-traces)

The local deployment runs four Spring Boot applications on the host and infrastructure in [Docker Compose](../Infrastructure/docker-compose.yml). The browser console ships with StarterService. The shared library runs inside each application.

## Routing and execution

```mermaid
flowchart TD
    UI[Workflow console] --> |Definitions and profiles| S[StarterService]
    API[HTTP client] --> S
    Admin[Kafbat] --> K[(Kafka)]
    K --> |Active listener| S
    S <-->|Flyway, routes and start keys| DB[(PostgreSQL)]
    Modeler[Camunda Modeler] -->|Deploy BPMN and DMN| C[Camunda cluster]
    S -->|Start or publish| C
    S -->|Instance metadata query| C
    C <-->|Activate and complete jobs| W[Spring Boot workers]
    W -->|Evaluate decision| C
    W -->|HTML email| Mail[SMTP]
    Op[Operate] -->|Inspect instance| C
```

| Boundary | Owner | Responsibility |
|---|---|---|
| Ingress | [StarterService](../StarterService/src/main/java/com/yogish/camunda/starterservice) | Resolve profile, name the message and submit a command |
| Configuration and history | [Flyway migrations](../StarterService/src/main/resources/db/migration) | Store definitions, route settings and direct-start associations |
| Orchestration | [Payment model](../examples/payment-initiatioon-flow/PAYMENT_INITIATION_PROCCESSOR_WORKFLOW.bpmn) | Control order, branch selection and process-variable mappings |
| Worker lifecycle | [common-library](../common-library/src/main/java/com/yogish/camunda/common/worker) | Activate jobs, restore trace context, resolve the output key, complete or fail |
| Business work | [Validator](../DataValidatorWorker) · [Transformer](../DataTransformerWorker) · [Notification](../MailNotificationWorker) | Validate JSON against a selected schema, transform a payload and submit mail |

### Start and delivery semantics

An active Kafka profile owns a listener. On restart the application restores enabled profiles. A delivery reloads its route, starts Zeebe and waits for acknowledgement before Kafka commits the offset. A crash between acceptance and commit can produce another instance. The stable Kafka message ID helps investigate replays. It does not guarantee exactly-once execution.

A console upload uses the profile directly and creates no Kafka record. An HTTP message start publishes to a subscription. Its publication key cannot identify a workflow instance. A callback can resume an existing instance without creating one.

Direct starts record a profile association after Zeebe accepts the command. A history write failure is logged and does not reissue the start. For a missing row, first check Operate and the starter logs. See [history recovery](kafka-inbound.md#profile-history-and-traces).

## Trace pipeline

```mermaid
flowchart TD
    S[Starter span] -->|W3C traceparent| V[workflowContext.traceContext]
    V -->|Restore context on activation| A[Validation span]
    V -->|Restore context on activation| B[Transformation span]
    V -->|Restore context on activation| C[Notification span]
    S --> O[OpenTelemetry Collector]
    A --> O
    B --> O
    C --> O
    O -->|OTLP| J[Jaeger]
    J <-->|Store and query spans| E[(Elasticsearch)]
    O --> Debug[Collector debug output]
```

A worker restores the stored parent when it activates a job. Worker spans can be siblings even when the BPMN tasks run sequentially. Read timing in Jaeger and control flow in Operate. The [Collector configuration](../Infrastructure/otel-collector-config.yml) sends traces to Jaeger and debug output. Jaeger uses Elasticsearch for persistence.

| Identifier | Use |
|---|---|
| Kafka topic, partition and offset | Locate the source record and investigate replay |
| Profile transport and ID | Separate Kafka and HTTP profile histories |
| Zeebe instance key | Open an exact instance in Operate. Keep it as a string in browser code. |
| Trace ID | Connect spans across asynchronous activities |
| `inbound.profile` and `camunda.process.instance.key` | Find a direct start in Jaeger without reading full workflow variables |

## What to check when execution stalls

1. **No record consumed** — check listener state, topic, group assignment and lag in Kafbat.
2. **Consumed but no visible instance** — inspect starter errors and the deployed process ID. Allow for indexing delay before resending.
3. **Instance waiting at a task** — compare the job type to the worker's local configuration. Inspect retries and the incident in Operate.
4. **Completed but missing traces** — check the Collector logs, exporter endpoint and Jaeger time window. Sampling and retention are independent of process history.
