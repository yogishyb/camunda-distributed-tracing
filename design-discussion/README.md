# Design discussion

**Branch:** `feature/add-distributed-tracing` · [PR #4](https://github.com/yogishyb/camunda-distributed-tracing/pull/4)

Open [index.html](index.html) locally in a browser for the full visual design record, decision rationale, pros/cons, and tomorrow's implementation plan. GitHub displays HTML source rather than a running page; clone or download the HTML file and open it. It contains offline diagram previews, editable Mermaid sources, and an optional online Mermaid rendering button. No runtime changes were made in this documentation commit.

- **Implemented:** shared tracing configuration, W3C workflowContext, REST starter and three worker instrumentation, retries, error spans, existing flat business variables.
- **Proposed:** nested businessData and workerData, custom header `workerOutputVariableName` with BPMN element ID fallback, controlled output mappings, collision/loop policies and parallel update verification.
- **Deferred:** intermediate eventData publisher, human tasks, Kafka integration, generic DMN lookup and production delivery.
- **Tomorrow:** confirm contract, migrate starter/worker models, implement resolver, verify nested mapping under parallel execution, update BPMN examples and run integration test. See the HTML for detailed acceptance criteria.

## Mermaid diagrams

The following diagrams render directly in GitHub's Markdown viewer. The HTML has the same sources, offline previews and explanatory context.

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
  client -->|"multipart POST"| starter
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
  end["Close scope / end span"]
  style end fill:#E5EEF9,stroke:#34629A,color:#17253A
  job --> restore
  restore --> work
  work --> decision
  decision -->|"success"| complete
  decision -->|"nonretryable"| permanent
  decision -->|"exception"| transient
  complete --> end
  permanent --> end
  transient --> end
```

### Proposed process variable ownership

The start request initializes the business input and context. Worker results and future message input have independent namespaces.

```mermaid
flowchart TD
  root["Process instance"]
  style root fill:#FFF1D8,stroke:#A66B20,color:#17253A
  ctx["workflowContext<br/>W3C trace context"]
  style ctx fill:#E5EEF9,stroke:#34629A,color:#17253A
  biz["businessData<br/>clientCode / schemaId / payload"]
  style biz fill:#E6F3EC,stroke:#3B765A,color:#17253A
  workers["workerData<br/>Named worker results"]
  style workers fill:#E6F3EC,stroke:#3B765A,color:#17253A
  events["eventData<br/>Future catch-event data"]
  style events fill:#EEE8F8,stroke:#7652A2,color:#17253A
  val["validation"]
  style val fill:#F3F5F8,stroke:#64748B,color:#17253A
  tr["transformation"]
  style tr fill:#F3F5F8,stroke:#64748B,color:#17253A
  mail["notification"]
  style mail fill:#F3F5F8,stroke:#64748B,color:#17253A
  root --> ctx
  root --> biz
  root --> workers
  root --> events
  workers --> val
  workers --> tr
  workers --> mail
```

### Proposed worker output resolution

Naming is a framework responsibility; BPMN output mappings remain the engine's propagation mechanism. The exact persistence strategy is pending review.

```mermaid
flowchart TD
  job["Activated job"]
  style job fill:#F3F5F8,stroke:#64748B,color:#17253A
  header["Nonblank custom header?"]
  style header fill:#FFF1D8,stroke:#A66B20,color:#17253A
  named["Use workerOutputVariableName"]
  style named fill:#EEE8F8,stroke:#7652A2,color:#17253A
  fallback["Use BPMN element ID"]
  style fallback fill:#EEE8F8,stroke:#7652A2,color:#17253A
  check["Validate name / collision policy"]
  style check fill:#EEE8F8,stroke:#7652A2,color:#17253A
  work["doWork returns JSON object"]
  style work fill:#E6F3EC,stroke:#3B765A,color:#17253A
  route["Prepare task result"]
  style route fill:#EEE8F8,stroke:#7652A2,color:#17253A
  mapping["BPMN output mapping"]
  style mapping fill:#FFF1D8,stroke:#A66B20,color:#17253A
  next["workerData.<name><br/>Available in parent scope"]
  style next fill:#E6F3EC,stroke:#3B765A,color:#17253A
  job --> header
  header -->|"yes"| named
  header -->|"no"| fallback
  named --> check
  fallback --> check
  check --> work
  work --> route
  route --> mapping
  mapping --> next
```

### Parallel jobs: lost update with full-map writes

Both workers can read the same version before either completes. Sending a replacement map from each job can lose the first result, even when Java uses ConcurrentHashMap.

```mermaid
flowchart TD
  initial["workerData = empty"]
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

### Preferred parallel-safe candidate: nested targets

Separate leaf updates avoid a client-side full-map replacement. Actual parallel behavior, scope and mapping semantics must be tested on the project's Camunda version.

```mermaid
flowchart TD
  a["Worker A: result"]
  style a fill:#E6F3EC,stroke:#3B765A,color:#17253A
  b["Worker B: result"]
  style b fill:#E6F3EC,stroke:#3B765A,color:#17253A
  ma["Target workerData.validation"]
  style ma fill:#FFF1D8,stroke:#A66B20,color:#17253A
  mb["Target workerData.transformation"]
  style mb fill:#FFF1D8,stroke:#A66B20,color:#17253A
  all["workerData<br/>validation + transformation"]
  style all fill:#E6F3EC,stroke:#3B765A,color:#17253A
  a --> ma
  b --> mb
  ma --> all
  mb --> all
```

### Future intermediate catch event

The publisher sends only eventData; mapping explicitly allows that variable to propagate. It must not include workflowContext even as null.

```mermaid
flowchart TD
  start["Initial start"]
  style start fill:#E5EEF9,stroke:#34629A,color:#17253A
  ctx["Persist workflowContext<br/>Stable trace parent"]
  style ctx fill:#E5EEF9,stroke:#34629A,color:#17253A
  wait["Intermediate catch event"]
  style wait fill:#FFF1D8,stroke:#A66B20,color:#17253A
  pub["Future REST / Kafka publisher"]
  style pub fill:#EEE8F8,stroke:#7652A2,color:#17253A
  ev["Publish eventData only"]
  style ev fill:#EEE8F8,stroke:#7652A2,color:#17253A
  next["Next worker reads original context<br/>and new event data"]
  style next fill:#E6F3EC,stroke:#3B765A,color:#17253A
  start --> ctx
  ctx --> wait
  pub --> ev
  ev -->|"correlate"| wait
  wait --> next
```
