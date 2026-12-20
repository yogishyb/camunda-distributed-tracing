# Payment initiation from input to email

[Architecture](architecture.md) · [Reference BPMN](../examples/payment-initiatioon-flow/PAYMENT_INITIATION_PROCCESSOR_WORKFLOW.bpmn) · [Schema registry DMN](../CamundaModeler/DMN/payment-schema-registry.dmn)

Use this walkthrough to follow one payment through the deployed workflow. The filenames and process ID below match the repository, including the spelling of `PROCCESSOR`.

## Execution pipeline

```mermaid
flowchart TD
    A[Payment received] --> B[Store the named message]
    B --> C[Validate payment]
    C -->|Read metadata| D[DMN selects a JSON schema]
    D --> E{Valid payload?}
    E -->|No| I[Incident for rejected input]
    E -->|Yes| G{Exclusive gateway}
    G -->|Default| H[JSLT builds HTML]
    G -.->|Condition is false| J[JSLT builds JSON]
    H --> F[Merge selected path]
    J --> F
    F --> N[Resolve recipient, subject and body]
    N --> M[Submit via SMTP]
    M --> Z[Store notification result and end]
```

The decision and schema validation run inside the validator job. The validation branch in the diagram describes its behavior. There is no separate validation gateway in the BPMN. The two transformers are alternatives. The JSON path is disabled by `=false` and lacks the HTML body expected by Notify.

## 1. Prepare the local services

Complete the [first run](../README.md#first-run). Deploy the linked DMN and BPMN to the same cluster and tenant. Use the lowercase, hyphenated DMN filename. Another file has the same decision ID and different rules. Confirm the deployed decision matches `Yogish` and `schema-v1`.

Start each worker in its own terminal at the repository root. Start only the validator and transformer if you want to inspect the process while it waits at Notify.

```bash
./gradlew :DataValidatorWorker:bootRun
```

```bash
./gradlew :DataTransformerWorker:bootRun
```

> [!WARNING]
> [EmailService](../MailNotificationWorker/src/main/java/com/yogish/camunda/mailnotification/service/EmailService.java) submits real HTML mail. The worker currently returns `SIMULATED` after that call. Do not use that label as a delivery guarantee. Use a private test cluster and ensure no other mail worker is consuming these jobs.

For an isolated local test, run a mail catcher with no external relay. This optional Mailpit container is separate from Compose.

```bash
docker run --rm --name payment-mailpit -p 127.0.0.1:1025:1025 -p 127.0.0.1:8025:8025 axllent/mailpit
```

In another terminal, run the worker with overrides scoped to that process. These settings disable SMTP authentication and TLS only for the loopback test sink.

```bash
SMTP_USERNAME=sender@example.test SMTP_PASSWORD=local-only \
SPRING_MAIL_HOST=127.0.0.1 SPRING_MAIL_PORT=1025 \
SPRING_MAIL_PROPERTIES_MAIL_SMTP_AUTH=false \
SPRING_MAIL_PROPERTIES_MAIL_SMTP_STARTTLS_ENABLE=false \
SPRING_MAIL_PROPERTIES_MAIL_SMTP_STARTTLS_REQUIRED=false \
./gradlew :MailNotificationWorker:bootRun
```

## 2. Configure a profile

Create a version 1 message definition named `PAYMENT_INITIATION_REQUEST_MSG` in the [console](http://127.0.0.1:8080/start-service/). Use the sample below. For a first payment, create an HTTP profile named `payment-demo` with action **Start process**, select the definition, set process ID `PAYMENT_INITIATION_PROCCESSOR_WORKFLOW` and activate it. Leave the workflow version empty for latest.

For Kafka, use the same definition and process ID with a dedicated topic and group. Follow the [Kafka setup](kafka-inbound.md#first-run). The definition version, workflow version, DMN schema ID and JSLT mapping version are separate settings.

## 3. Send one payment

Paste this business JSON into **Send payload** or save it as `payment.json` and choose **Upload file**. The [original fixture](../examples/payment-initiatioon-flow/test-files/psyment-initiation-payload.json) contains a recipient address. The example below substitutes a test mailbox.

```json
{
  "metadata": {
    "clientCode": "Yogish",
    "schemaId": "schema-v1",
    "clientMail": "recipient@example.test"
  },
  "paymentId": "PAY-000001",
  "amount": 1250.75,
  "currency": "INR",
  "beneficiary": {
    "name": "DoomsDay",
    "accountId": "ACCT000123"
  }
}
```

Alternatively, send that file through the active HTTP profile.

```bash
curl -i http://127.0.0.1:8080/start-service/ingestion/payment-demo \
  -F 'payloadFile=@payment.json;type=application/json'
```

Choose one submission path per test. Publishing in Kafbat exercises the listener. The console upload starts a workflow directly. Each submission can send another email.

## 4. Verify the result

Open the instance key in Operate. The original payment is a serialized string at `MESSAGES_DATA.PAYMENT_INITIATION_REQUEST_MSG.payload`. The validator uses FEEL to parse its metadata for the DMN. JSLT reads the payment from the same slot.

| Task | Completion source | Process target |
|---|---|---|
| Validate | `=workerResult.validationResult` | `workerOutputData.validationResult` |
| Selected transformer | `=workerResult.transformationResult` | `workerOutputData.transformationResult` |
| Notify | `=workerResult.notification` | `workerOutputData.notificationResult` |

The shared handler returns one named result in `workerResult`. BPMN owns the persistent destination. Keeping these names separate prevents the task-local response from shadowing the process-level collection. Notice how the notification alias and destination differ.

```mermaid
sequenceDiagram
    participant Z as Zeebe
    participant W as Worker
    participant D as Process state
    Z->>W: Activate job with variables and task headers
    W->>W: Resolve workerOutputKeyName
    W-->>Z: Complete with workerResult and one named value
    Z->>D: Apply BPMN output mapping
    D-->>Z: Make saved outputs available to the next task
```

Check the following in order.

1. `workerOutputData.validationResult.valid` is true and schema type is JSON.
2. `workerOutputData.transformationResult.transformedPayload.htmlBody` contains the formatted payment. Notify reads the recipient from `metadata.clientMail` and builds the subject from the payment ID.
3. Open [Mailpit](http://localhost:8025) to inspect the actual message. Check `workerOutputData.notificationResult.status` in Operate.
4. Open **Jaeger** from the profile history row. Match `inbound.profile` and `camunda.process.instance.key` to the start. Use the trace to inspect worker timings.

## Troubleshooting

| Symptom | First check |
|---|---|
| DMN decision missing | Confirm decision ID `payment-schema-registry`, cluster and Camunda tenant. |
| No schema matched | Verify the deployed rule and exact string values of `metadata.clientCode` and `metadata.schemaId`. |
| Payment null for null | Inspect the named slot and decoded payload. The mapping expects top-level `paymentId` and `beneficiary.name`. |
| Two transformation keys | Compare the deployed source and target names. This model uses only `transformationResult`. A new deployment does not rename old variables. |
| Earlier outputs disappear | Check that each source starts with `workerResult` and each target starts with `workerOutputData`. Inspect the deployed BPMN version. |
| Notify waits or fails | Check the worker job type, mail sink, address, SMTP settings and the HTML branch. Check for prior delivery before retrying. |
