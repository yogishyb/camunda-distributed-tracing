# Design discussion

For the current implementation, see [runtime architecture](../docs/architecture.md) and the [payment pipeline](../docs/payment-initiation.md). The diagrams below also cover earlier design decisions.

[Visual guide](index.html) · [POJOs and FEEL mappings](contract.md) · [Requests and expected results](../examples/payment-processor/requests/README.md)

Download index.html and open it locally for offline previews. The optional Mermaid renderer loads from a CDN. GitHub renders the Mermaid diagrams below.

## Architecture decisions

| Choice | Benefit | Cost or constraint |
|---|---|---|
| Shared SDK and generic job handler | One place for tracing, lifecycle, errors and retry policy | Shared releases affect all four applications. Keep business rules in the workers. |
| Persist a W3C start parent | Workers can resume after waits without knowing the next task. Trace ID, parent ID and flags survive. | Sibling spans describe lineage. Operate shows BPMN order. Long waits need retention planning. |
| Four typed root fields | Framework context, messages, outputs and decisions have separate owners. Dynamic entries support new workflows. | Older flat-variable definitions need migration. Slot names must match FEEL expressions. |
| String payload and structured attributes | Malformed files reach the validator. Attributes support lookup and correlation without reading payment fields in Java. | A raw JSON string cannot be navigated as a FEEL object. |
| DMN header plus FEEL input context | One validator handles payments and claims. The factory selects the schema validator. | Workflow designers must supply the correct lookup fields. A missing mapping or invalid schema causes an incident with zero retries. |
| Single named result per task | Avoids overwriting an entire map from a stale parallel snapshot. Other tasks read results through FEEL. | The header and the mapping must agree. Repeated names replace the same property. |
| Explicit message event mappings | User controls logical message names and correlation keys without imposed prefixes. | Reused names and keys can route a message to unintended subscriptions. Publication acknowledgement does not prove correlation. |

## What remains open

Live broker, DMN, parallel completion and Jaeger checks require the runtime stack. Kafka connection profiles, custom modeling UI, human task instrumentation and an extractor for derived decisions remain future work. A future UI can show the internal message reference alongside the external message name and generate the output target.

## Mermaid diagrams

### Runtime architecture

Solid arrows indicate requests, job activation/completion or telemetry export. Camunda owns execution order; the applications export independently.

```mermaid
flowchart TD
  client["REST client"]
  style client fill:#F3F5F8,stroke:#64748B,color:#17253A
  starter["StarterService"]
  style starter fill:#E5EEF9,stroke:#34629A,color:#17253A
  zeebe["Camunda / Zeebe"]
  style zeebe fill:#FFF1D8,stroke:#A66B20,color:#17253A
  validator["DataValidatorWorker"]
  style validator fill:#E6F3EC,stroke:#3B765A,color:#17253A
  dmn["DMN schema registry"]
  style dmn fill:#FFF1D8,stroke:#A66B20,color:#17253A
  transform["DataTransformerWorker"]
  style transform fill:#E6F3EC,stroke:#3B765A,color:#17253A
  mail["MailNotificationWorker"]
  style mail fill:#E6F3EC,stroke:#3B765A,color:#17253A
  collector["OTel Collector"]
  style collector fill:#E5EEF9,stroke:#34629A,color:#17253A
  jaeger["Jaeger"]
  style jaeger fill:#E5EEF9,stroke:#34629A,color:#17253A
  es["Elasticsearch"]
  style es fill:#E5EEF9,stroke:#34629A,color:#17253A
  client -->|"HTTP POST"| starter
  starter -->|"start + context"| zeebe
  zeebe -->|"activate"| validator
  validator -->|"complete / fail"| zeebe
  validator -->|"evaluate"| dmn
  zeebe -->|"activate"| transform
  transform -->|"complete"| zeebe
  zeebe -->|"activate"| mail
  mail -->|"complete"| zeebe
  starter -->|"OTLP/HTTP"| collector
  validator --> collector
  transform --> collector
  mail --> collector
  collector -->|"OTLP/gRPC"| jaeger
  jaeger -->|"store spans"| es
```

### Trace tree (not BPMN order)

Every job attempt has its own span ID and the original trace ID. The persisted parent can end before any worker starts.

```mermaid
flowchart TD
  http["POST /start<br/>SERVER"]
  style http fill:#E5EEF9,stroke:#34629A,color:#17253A
  start["camunda.workflow.start<br/>CLIENT"]
  style start fill:#E5EEF9,stroke:#34629A,color:#17253A
  val["camunda.job.data-validator<br/>CONSUMER"]
  style val fill:#E6F3EC,stroke:#3B765A,color:#17253A
  lookup["dmn.schema.lookup"]
  style lookup fill:#E6F3EC,stroke:#3B765A,color:#17253A
  schema["json.schema.validate"]
  style schema fill:#E6F3EC,stroke:#3B765A,color:#17253A
  trans["camunda.job.data-transformer<br/>CONSUMER"]
  style trans fill:#E6F3EC,stroke:#3B765A,color:#17253A
  mail["camunda.job.mail-notification<br/>CONSUMER"]
  style mail fill:#E6F3EC,stroke:#3B765A,color:#17253A
  http --> start
  start --> val
  start --> trans
  start --> mail
  val --> lookup
  val --> schema
```

### Job handling and failures — implemented

The shared handler records failures, issues the appropriate Zeebe command, and ends the span in finally. A command failure is also traced.

```mermaid
flowchart TD
  job["Activated job"]
  style job fill:#F3F5F8,stroke:#64748B,color:#17253A
  restore["Extract context / start span"]
  style restore fill:#E5EEF9,stroke:#34629A,color:#17253A
  work["doWork()"]
  style work fill:#E6F3EC,stroke:#3B765A,color:#17253A
  decision["Result?"]
  style decision fill:#FFF1D8,stroke:#A66B20,color:#17253A
  complete["Complete job"]
  style complete fill:#E6F3EC,stroke:#3B765A,color:#17253A
  permanent["Permanent failure<br/>zero retries / incident"]
  style permanent fill:#FCE8E6,stroke:#A7443C,color:#17253A
  transient["Transient failure<br/>decrement retry budget"]
  style transient fill:#FCE8E6,stroke:#A7443C,color:#17253A
  finish["Close scope / end span"]
  style finish fill:#E5EEF9,stroke:#34629A,color:#17253A
  job --> restore
  restore --> work
  work --> decision
  decision -->|"success"| complete
  decision -->|"nonretryable"| permanent
  decision -->|"exception"| transient
  complete --> finish
  permanent --> finish
  transient --> finish
```

### Four root variables

Every incoming message has one named slot. The decisions container is reserved for future derived values.

```mermaid
flowchart TD
  A["WorkflowVariables"]
  B["workflowContext"]
  C["MESSAGES_DATA"]
  D["workerOutputData"]
  E["decisions"]
  F["paymentReceived"]
  G["paymentApproved"]
  H["paymentSettled"]
  A --> B
  A --> C
  A --> D
  A --> E
  C --> F
  C --> G
  C --> H
```

### Typed worker execution

Task inputs remain local. BPMN explicitly persists the named output.

```mermaid
flowchart TD
  A["FEEL maps workerConfig"]
  B["Read typed job variables"]
  C["Restore trace and resolve output name"]
  D["Execute typed doWork"]
  E["Return workerResult.validation"]
  F["BPMN maps workerOutputData.validation"]
  A --> B
  B --> C
  C --> D
  D --> E
  E --> F
```

### Parallel jobs: lost update with full-map writes

Both workers can read the same version before either completes. Sending a replacement map from each job can lose the first result, even when Java uses ConcurrentHashMap.

```mermaid
flowchart TD
  initial["workerOutputData = empty"]
  style initial fill:#FFF1D8,stroke:#A66B20,color:#17253A
  a["Worker A reads empty map"]
  style a fill:#E6F3EC,stroke:#3B765A,color:#17253A
  b["Worker B reads empty map"]
  style b fill:#E6F3EC,stroke:#3B765A,color:#17253A
  writea["A completes: validation only"]
  style writea fill:#E6F3EC,stroke:#3B765A,color:#17253A
  writeb["B completes: transformation only"]
  style writeb fill:#FCE8E6,stroke:#A7443C,color:#17253A
  final["Final map: transformation only<br/>Validation lost"]
  style final fill:#FCE8E6,stroke:#A7443C,color:#17253A
  initial --> a
  initial --> b
  a --> writea
  b --> writeb
  writea -->|"B completes later"| writeb
  writeb --> final
```

### Independent parallel outputs

The parallel-results model tests two calls to the same job type with distinct output names.

```mermaid
flowchart TD
  A["Parallel split"]
  B["Explicit name first"]
  C["Generated data_transformer_B"]
  D["workerOutputData.first"]
  E["workerOutputData.data_transformer_B"]
  F["Join and inspect both results"]
  A --> B
  A --> C
  B --> D
  C --> E
  D --> F
  E --> F
```

### Payment message lifecycle

Both start routes supply trace context. Each catch event maps its connectionProfileInboundMessage independently.

```mermaid
flowchart TD
  A["Message start"]
  B["MESSAGES_DATA.paymentReceived"]
  C["Validate payment"]
  D["Wait for paymentApproved"]
  E["MESSAGES_DATA.paymentApproved"]
  F["Wait for paymentSettled"]
  G["MESSAGES_DATA.paymentSettled"]
  H["Transform and notify"]
  A --> B
  B --> C
  C --> D
  D --> E
  E --> F
  F --> G
  G --> H
```
