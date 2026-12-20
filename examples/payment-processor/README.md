# Payment processor schema validation

> **Version note** — Use the [payment initiation workflow](../../docs/payment-initiation.md) for a current end-to-end example. Older settlement and claim models illustrate individual concepts. Check their output sources against `workerResult` before deployment. The transformer currently exposes `workerResult` instead of persisted `workerOutputData` to JSLT, so examples reading prior worker results need adaptation. The mail worker takes `to`, `subject` and `body` and calls SMTP.

## 1. Register the schema in a DMN decision

Open [payment-schema-registry.dmn](../../CamundaModeler/DMN/payment-schema-registry.dmn) in Camunda Modeler, or create a decision table manually.

- Decision ID: `payment-schema-registry` (configured in the BPMN decisionId task header).
- Hit policy: UNIQUE (one row per client/schema pair).
- Input expressions: `clientCode` and `schemaId`, both string.
- Output names: `schemaType` and `schema`, both string.

| clientCode | schemaId | schemaType | schema |
|---|---|---|---|
| `"CLIENT-A"` | `"PAYMENT-V1"` | `"JSON"` | JSON schema serialized as a FEEL string |

For a manual row, serialize the schema as a quoted, escaped FEEL string. This command prints the expression to paste into the schema output cell:

```bash
python3 -c 'import json; print(json.dumps(json.dumps(json.load(open("examples/payment-processor/payment-request.schema.json")), separators=(",", ":"))))'
```

Deploy the decision to your local Camunda cluster yourself. The worker evaluates the latest deployed decision by ID using only the client and schema identifiers, within the job tenant. Keep schema IDs immutable: create a new ID such as PAYMENT-V2 for changed rules. Do not change existing definitions while a process may still use them.

## 2. Model your payment workflow

See the [scenario guide](requests/README.md) for direct starts, a message start and two catch events, parallel outputs and a second DMN using tenantId and revision. Follow the [worker contract](../../design-discussion/contract.md) for task-specific headers and mappings. The [payment-events transformer](../../docs/transformer.md) reads the workflow root and omits workerConfig.

Add a service task immediately after the start event, before payment processing. Set its job type to `data-validator` and retries to 3. A success completes the task and sets `workerOutputData.validation.valid` to true. A permanent validation/configuration failure fails the job with zero retries and opens an incident in Operate. It does not cancel or terminate the process instance; an operator can fix the registration or variables and resolve the incident. A transient Camunda client exception uses the normal retry budget and backoff.

The existing [data-processing example](../../CamundaModeler/BPMN/data-processing.bpmn) also contains this task and can be used for a smoke test. The [PAYMENT_PROCESSOR model](../../CamundaModeler/FORMS/PAYMENT_PROCESSOR.bpmn) is left untouched for your design. Insert the validation task before its gateway when you are ready to deploy it.

## 3. Start the applications

```bash
./gradlew :StarterService:bootRun
./gradlew :DataValidatorWorker:bootRun
```

Deploy a BPMN process of your choice with the validation task, then call the starter:

```bash
curl -fS http://localhost:8080/start-service/start/file \
  -F workflowName=data-processing \
  -F workflowVersion=LATEST \
  -F 'attributes={"clientCode":"CLIENT-A","schemaId":"PAYMENT-V1"}' \
  -F 'payloadFile=@examples/payment-processor/valid-payment.json;type=application/json'
```

For the existing demo, use `workflowName=data-processing` instead. Start its remaining workers if needed. The endpoint returns the instance key as soon as the instance is created; use Operate to observe asynchronous validation.

After the start mapping, the UTF-8 file is in `MESSAGES_DATA.paymentReceived.payload` and the parsed object is in `MESSAGES_DATA.paymentReceived.attributes`. The payment BPMN maps the manual test key @manual to paymentReceived.

## 4. Test cases

| File or request change | Expected result |
|---|---|
| valid-payment.json | Validation succeeds, task completes |
| invalid-payment.json | JSON schema violation, incident with 0 retries |
| malformed-payment.json | Invalid JSON, incident with 0 retries |
| Unknown client code or schema ID | Missing registration, incident with 0 retries |
| schemaType other than JSON | Unsupported schema type, incident with 0 retries |
| Camunda temporarily unavailable during lookup | Normal retry/backoff |

The validator supports JSON Schema Draft 2020-12, format assertions, strict JSON parsing (no duplicate keys or trailing content), up to 256 KiB of UTF-8 payload and 64 Ki characters of schema. Only document-local reference fragments are accepted; remote/file schema resolution is disabled. DMN schemas should be authored by trusted administrators and reviewed for recursion and expensive regex patterns. Limit workflow start authorization and validate the caller's right to use the supplied client code at your authentication boundary before production deployment. The example local server does not implement authentication.

Run automated tests with `./gradlew test`. No DMN is deployed automatically.
