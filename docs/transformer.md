# Data Transformer | From one payload to a complete payment

> **Version note** — Use the [payment initiation workflow](payment-initiation.md) for a current end-to-end example. Older settlement and claim models illustrate individual concepts. Check their output sources against `workerResult` before deployment. The transformer currently exposes `workerResult` instead of persisted `workerOutputData` to JSLT, so examples reading prior worker results need adaptation. The mail worker takes `to`, `subject` and `body` and calls SMTP.

## The interview version

> I started with a Zeebe worker that uppercased a string to prove job activation and completion. I moved the transformation rules into JSLT so a workflow author could change the target JSON without releasing Java code. The next requirement changed the design. A payment arrived first, approval and settlement arrived later, and the outgoing message needed fields from all three plus a validator result. Our FEEL input selected just the payment. The missing data was a consequence of that choice.
>
> I considered binding each source to an alias in BPMN. That would keep the mapping portable, but every new dependency would require coordinating the BPMN bindings and the JSLT expression. Our processes already shared four root variables. I made those four the only transformer input and kept narrow typed inputs for other workers. I kept the output narrow too. If two parallel workers each returned an old copy of the state, one could erase the other's work.
>
> I tested the actual BPMN expression with the three message fixtures and a simulated validator result. The trade-off is that mapping authors must understand our variable contract and can read more data. For a cross-client mapping with different message names, I would reconsider aliases.

## Decision record

| Stage | Benefit | Cost and decision |
|---|---|---|
| 1. Hardcoded trim and uppercase | Proved the worker lifecycle quickly | Changes every string, even JSON keys. Removed after the prototype. |
| 2. Inline JSLT on a single payload | Reusable engine, short paths, rules deployed with BPMN | The selected payload hides siblings. Retired to keep one input contract. |
| 3. Named sources via FEEL, considered | Explicit dependencies and stable aliases across clients | FEEL and JSLT both need maintenance. Good when portability matters. No dedicated sources mode was built. |
| 4. Pass MESSAGES_DATA, considered | All incoming messages in one object | Misses earlier worker results and decisions. |
| 5. Four workflow namespaces, implemented | One expression can combine messages, results, metadata and decisions | Wider access and coupling to names. Every mapping now starts at the same root. |

We briefly supported both a selected payload and the workflow root. That made the meaning of a path depend on a task setting. We removed that setting and migrated every example. Even a single-payment expression now starts at .MESSAGES_DATA.paymentReceived.payload.

## What runs

```mermaid
flowchart TD
  Start[Payment received] --> Validate[Validate payment]
  Validate --> Approval[Catch approval]
  Approval --> Settlement[Catch settlement]
  Settlement --> Transform[Run inline JSLT]
  Transform --> Output[Map named result]
  Output --> Notify[Send notification text]
```

1. The start and catch events persist the incoming envelope in separate MESSAGES_DATA slots. The payment ID correlates callbacks. The workflow waits for both events before scheduling Transform. The transformer never waits or queries for messages.
2. AbstractJobHandler restores tracing. The validator and notification worker require workerConfig. DataTransformerWorker always reads the workflow root.
3. The transformer reads the activation JSON and retains workflowContext, MESSAGES_DATA, workerResult and decisions when present. Unrelated roots and task locals are excluded. There is no extra wrapper. workflowContext currently contains traceContext. The business payment ID lives in the message.
4. WorkflowMapping resolves the three inline headers, compiles JSLT with imports disabled and applies it. A let binding is local to this evaluation. It writes no process variables. The helper parses only selected serialized payloads, preserving ordinary strings such as account numbers.
5. The worker completes with workerResult.transformation.transformedPayload. The BPMN output mapping persists one named entry. The older BPMN passes only notification text. The current SMTP worker requires recipient, subject and body. Use distinct output targets for parallel branches and a join before reading both. Concurrent writes to the same target still conflict.

## Configure Camunda Modeler

Open [payment-events.bpmn](../CamundaModeler/BPMN/payment-events.bpmn) and select Transform. Use a service task with job type `data-transformer`. Remove the input mapping on this task only. Set these static task headers.

| Header | Value |
|---|---|
| workerOutputKeyName | transformation |
| mappingName | payment-settlement |
| mappingVersion | 1 |
| mappingExpression | Paste the full contents of [settlement.jslt](../examples/transformer/settlement.jslt) as plain text |

Do not prefix JSLT with an equals sign. The BPMN stores the expression inline. The .jslt file is a readable copy, so editing it alone does not change a deployment. The test compares the two. In raw XML, escape quotes as &amp;quot; and preserve line breaks with &amp;#10;.

| Location | FEEL source | Target |
|---|---|---|
| Approval catch output | `=context merge([MESSAGES_DATA, connectionProfileInboundMessage])` | MESSAGES_DATA |
| Settlement catch output | `=context merge([MESSAGES_DATA, connectionProfileInboundMessage])` | MESSAGES_DATA |
| Transform output | `=workerResult.transformation` | workerOutputData.transformation |
| Legacy Notify input | `={ payload: workerOutputData.transformation.transformedPayload.notification }` | workerConfig |

Keep the output alias aligned with the FEEL source. This change breaks old payload-only mappings. Drain existing instances or migrate them before switching workers. Update all expressions to start at the workflow root, remove transformer inputs and deploy the revised BPMN.

## Reproduce the examples

**Three-message settlement.** Follow the [local startup and message commands](../examples/payment-processor/requests/README.md#message-start-and-two-intermediate-messages). Deploy the BPMN and the payment schema decision first. Start with message-start.json, then publish approval.json and settlement.json. Check workerOutputData.transformation.transformedPayload in Operate.

```json
{
  "transactionId": "PAY-000001",
  "amount": 1250.75,
  "approval": "APPROVED",
  "settlement": "SETTLED",
  "validated": true,
  "notification": "Payment PAY-000001 is SETTLED"
}
```

**Two-message external validation.** Compare the [input](../examples/transformer/enrichment-input.json), [mapping](../examples/transformer/enrichment.jslt) and [expected output](../examples/transformer/enrichment-output.json). This is a standalone test fixture. To use it in a process, correlate a validationResponse event by payment ID and map its incomingMessage to MESSAGES_DATA.validationResponse. Populate workerOutputData.customerLookup and decisions.requiresApproval before Transform. Use the same headers with mappingName set to enrichment, version 1 and the enrichment expression. This target has no notification field. Bind its consumer to the structured result. The example deliberately combines text and object payloads. The current starter sends text.

**Run locally without a broker** from the repository root.

```bash
./gradlew :DataTransformerWorker:test :StarterService:test
./gradlew clean test
```

RootMappingTest invokes the real handler with mocked Zeebe commands. It checks result-only completion, missing callbacks, namespace filtering and the BPMN expression. WorkflowContractTest checks the task mappings. These tests do not execute FEEL, message correlation or a deployed broker.

## Failure modes and production trade-offs

- Missing paths can silently omit fields in JSLT. Guard required values explicitly with error(). The enrichment example also checks payment ID equality. A false decision is valid. These examples check required fields, not full schemas or every possible business status.
- Missing headers, malformed selected JSON, JSLT errors and null results fail with zero retries. Inspect the mapping name/version and source paths. Correct instance data before retrying. A changed inline expression requires a new deployment and a plan for existing instances. A retry alone cannot update an old definition.
- The worker reads an activation snapshot. It currently fetches all visible variables and parses the job again. Removing an input mapping does not reduce network traffic. Measure payload sizes, allocation and compilation time before adding fetch filters or a bounded cache.
- Only trusted authors should deploy expressions. Filtering roots still exposes sensitive fields inside those roots. A mapping can deliberately copy them. Review target fields, avoid logging payloads and keep restricted workflows on narrow inputs. Disabled imports provide no CPU or memory isolation.
- Inline name and version are labels. The BPMN expression is authoritative. A future designer could bind versioned source and target schemas, preview against sample JSON, then publish an immutable mapping keyed by tenant, name and version. Preserve older inline definitions. Include expression identity in any inline cache key because labels can repeat.
