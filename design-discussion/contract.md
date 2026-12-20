# Workflow variable contract

The [Data Transformer](../docs/transformer.md) always reads the four roots below. Leave its inputs empty and keep its output mapping.

## Data ownership

The Java 21 record `WorkflowVariables` represents process state. Its fields are independent Zeebe variables. There is no fifth wrapper variable. The following example shows the state after approval, before settlement. IDs and payloads are illustrative.

```json
{
  "workflowContext": {
    "traceContext": {
      "traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
      "tracestate": null
    }
  },
  "MESSAGES_DATA": {
    "paymentReceived": {
      "messageId": "pay-001",
      "messageName": "paymentReceived",
      "contentType": "application/json",
      "payload": "{\"amount\":100}",
      "attributes": {"paymentId":"PAY-000001","clientCode":"CLIENT-A","schemaId":"PAYMENT-V1"},
      "receivedAt": "2026-12-20T10:00:00Z"
    },
    "paymentApproved": {
      "messageId":"apr-001",
      "messageName":"paymentApproved",
      "contentType":"application/json",
      "payload":"{\"status\":\"APPROVED\"}",
      "attributes":{},
      "receivedAt":"2026-12-20T10:01:00Z"
    }
  },
  "workerOutputData": {"validation":{"valid":true,"schemaType":"JSON"}},
  "decisions": {}
}
```

| Field | Java type | Who writes it |
|---|---|---|
| workflowContext | WorkflowContext containing TraceContext | Direct starter or message start. W3C traceparent and optional tracestate are strings. |
| MESSAGES_DATA | Map&lt;String, InboundMessage&gt; | BPMN event output mappings. Each named slot holds its latest message. |
| workerOutputData | Map&lt;String, JsonNode&gt; | BPMN worker output mappings. Each task returns only its own typed result. |
| decisions | Map&lt;String, JsonNode&gt; | Initialized empty. Reserved for future derived values that simplify gateway expressions. |

InboundMessage has String messageId, messageName, contentType and payload, a Map&lt;String, JsonNode&gt; of attributes and an Instant receivedAt. The server assigns the timestamp and generates an ID if omitted. Payload is the original JSON text so the validator handles malformed input. FEEL can read structured attributes directly. To correlate payments use `=MESSAGES_DATA.paymentReceived.attributes.paymentId`. A future extractor could project selected values into decisions. No custom expression language or extractor runs today.

## Ingestion and event mappings

The HTTP field is `incomingMessage`. StarterService constructs an InboundMessage and sends it as `ingestionMessage` for direct starts, message starts and callbacks. Java never selects a MESSAGES_DATA key. The server-assigned messageName identifies the envelope or subscription. A BPMN output target is a literal path selected by the workflow author.

In Modeler, select the start event and add these Outputs. Use the payment target for data-processing, parallel-results, payment-events and PAYMENT_PROCESSOR. For CLAIM_VALIDATION_WF, target MESSAGES_DATA with the Kafka envelope or wrap the HTTP ingestionMessage under CLAIM_RECEIVED_MESSAGE. Forward workflowContext. The validator output creates workerOutputData when needed.

| FEEL source | Target |
|---|---|
| `=ingestionMessage` | `MESSAGES_DATA.paymentReceived` or `MESSAGES_DATA.CLAIM_RECEIVED_MESSAGE` |
| `=workflowContext` | `workflowContext` |
| `={}` | `workerOutputData` |
| `={}` | `decisions` |

Direct creation supplies root variables. The source ingestionMessage can remain at process scope after mapping. Consumers read the named slot. For an intermediate catch, add only the message output. Initializing the other roots again would erase prior worker results and decisions.

Deploy updated models and starter together. Drain old subscriptions before switching callback envelopes. Older deployed definitions that read incomingMessage or expect prebuilt MESSAGES_DATA need migration before use with this starter.

| POST under /start-service | Request | Zeebe operation | Response |
|---|---|---|---|
| /ingestion/{profile} | Raw JSON or multipart | Start using the linked process and definition | 200 with instanceId and resolved version |
| /start/file | Multipart file and JSON attributes | Create an instance directly with the uploaded payload | 200 with instanceId and resolved version |
| /start | JSON StartRequest | Create an instance directly with MessageStartVariables and the requested version or latest | 200 with instanceId and resolved version |
| /messages/{profile} (message start) | JSON CorrelationRequest | Publish MessageStartVariables with ingestionMessage and workflowContext | 202 with messageId and messageKey |
| /messages/{profile} (callback) | JSON CorrelationRequest | Publish MessageVariables with ingestionMessage alone | 202 with messageId and messageKey |

See [HTTP profile setup](../docs/http-profiles.md). The HTTP entry points return X-Trace-Id. HTTP clients omit messageName. HTTP profiles resolve message names from PostgreSQL. Manual starts omit the name. For file uploads, send attributes as a JSON object in a text form field. Use {} for no attributes. An intermediate publication has its own HTTP trace and never sends the original workflow context. Later jobs restore the start parent. An incoming callback trace is not linked automatically.

All publication routes use Zeebe's publish command. The configured name and correlation key determine the subscription. The endpoint path alone cannot constrain which process receives a publication. Choose unambiguous names and keys, including across versions and processes. The platform adds no workflow prefix. An acknowledgement only confirms publication. Zero TTL requires an active subscription, while positive TTL permits buffering. Use fresh message IDs for new events. Message IDs alone do not guarantee permanent deduplication.

In payment-events.bpmn the message start maps `=ingestionMessage` to `MESSAGES_DATA.paymentReceived`, forwards workflowContext and initializes workerOutputData and decisions with `={}`. The two catches map `=ingestionMessage` to `MESSAGES_DATA.paymentApproved` and `MESSAGES_DATA.paymentSettled`. The BPMN target is the internal reference for subsequent FEEL expressions. It can differ from the external subscription name. A future modeler can display the internal reference and generate this mapping. A repeated write to one slot replaces the previous value. Choose distinct slots for independent events.

## Worker contract

[See the full process JSON and worker contract](../docs/worker-contract.md) for the claim example, task headers, evaluated workerConfig and completion result.

Redeploy the updated BPMN before switching workers. Existing instances with the previous task mappings need migration or their original workers. For payment validation the task-local `workerConfig` contains two fields.

```text
={
  payloadToValidate: MESSAGES_DATA.paymentReceived.payload,
  dmnLookupParameters: {
    clientCode: MESSAGES_DATA.paymentReceived.attributes.clientCode,
    schemaId: MESSAGES_DATA.paymentReceived.attributes.schemaId
  }
}
```

The payload remains a JSON string. The decision receives only the lookup parameters. The notification task keeps its own `workerConfig.payload` field. The transformer reads the workflow root directly.

1. By default, map one FEEL context to the task-local variable `workerConfig`. The common handler deserializes JobVariables, restores context and converts the input to a worker-specific Java record.
2. The validator reads the static `decisionId` task header and passes only `workerConfig.dmnLookupParameters` into the DMN in the job tenant. The payment model uses clientCode and schemaId. The claim model reads tenantId and numeric revision from the JSON payload using FEEL from json(). The DMN must return schemaType and schema. JSON is currently supported.
3. The worker returns a typed result. The shared handler wraps it in `result.<name>`. It never sends the activated input or a snapshot of the process state back.
4. Set `workerOutputName` to a simple identifier, for example validation. When missing or blank, the handler derives jobType_elementId, replaces punctuation with underscores and prefixes an underscore if needed. Verify uniqueness after normalization. Avoid FEEL reserved words.
5. Configure the BPMN output mapping from `=result.validation` to `workerOutputData.validation`. Without this mapping the temporary result may propagate to the root. The header alone cannot change deployed BPMN. Future modeling tools can generate the source and target together. Explicit extra outputs are possible by author choice. Never map to workflowContext.

| Task | Input | Typed output | Next reference |
|---|---|---|---|
| Validator | payloadToValidate, dmnLookupParameters | valid, schemaType | =workerOutputData.validation.valid |
| Transformer | Four workflow roots, no input mapping | transformedPayload | =workerOutputData.transformation.transformedPayload |
| Notification | payload from transformer | status | =workerOutputData.notification.status |

The examples use one small output per job to avoid stale full-map writes. Native nested targets preserve sibling fields. Parallel branches writing the same slot still conflict. Test the deployed engine with parallel-results.bpmn and both completion orders. Each loop iteration writing the same path replaces the previous result. History needs a separate design.

## Deployment considerations

Multipart uploads moved to `/start/file`. The workflow contract changes the deployed task inputs, outputs and required headers. Drain old definitions or isolate old and new workers by job type during migration. Deploy the updated models before starting new tests. The local profile assumes trusted callers and trusted BPMN/DMN authors. Before production, authorize incoming messages and schema attributes, protect payloads in process storage and limit request sizes upstream. Traces omit raw payloads. The transformer executes JSLT and mail is simulated.

[Run the scenarios](../examples/payment-processor/requests/README.md) · [Tracing details](../docs/distributed-tracing.md) · [Camunda variable mappings](https://docs.camunda.io/docs/components/concepts/variables/)
