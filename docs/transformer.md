# Data Transformer | From one payload to a complete payment

## The interview version

> I started with a Zeebe worker that uppercased a string to prove job activation and completion. I moved the transformation rules into JSLT so a workflow author could change the target JSON without releasing Java code. The next requirement changed the design. A payment arrived first, approval and settlement arrived later, and the outgoing message needed fields from all three plus a validator result. Our FEEL input selected just the payment. The missing data was a consequence of that choice.
>
> I considered binding each source to an alias in BPMN. That would keep the mapping portable, but every new dependency would require coordinating the BPMN bindings and the JSLT expression. Our processes already shared four root variables. I let a transformer explicitly opt into those four and kept narrow typed inputs for other workers. I kept the output narrow too. If two parallel workers each returned an old copy of the state, one could erase the other's work.
>
> I tested the actual BPMN expression with the three message fixtures and a simulated validator result. The trade-off is that mapping authors must understand our variable contract and can read more data. For a cross-client mapping with different message names, I would reconsider aliases.

## Decision record

| Stage | Benefit | Cost and decision |
|---|---|---|
| 1. Hardcoded trim and uppercase | Proved the worker lifecycle quickly | Changes every string, even JSON keys. Retained only for existing mapped tasks without mapping headers. |
| 2. Inline JSLT on workerInput.payload | Reusable engine, short paths, rules deployed with BPMN | The selected payload hides siblings. Still the simplest choice for [data-processing](../processes/data-processing.bpmn). |
| 3. Named sources via FEEL, considered | Explicit dependencies and stable aliases across clients | FEEL and JSLT both need maintenance. Good when portability matters. No dedicated sources mode was built. |
| 4. Pass messageData, considered | All incoming messages in one object | Misses earlier worker results and decisions. |
| 5. Four workflow namespaces, implemented | One expression can combine messages, results, metadata and decisions | Wider access and coupling to names. Explicit opt-in keeps existing tasks stable. |

For example, the alias design could use the existing mapped mode with a FEEL input targeting workerInput.

```feel
={ payload: { payment: messageData.paymentReceived.payload,
              approval: messageData.paymentApproved.payload } }
```

JSLT would see .payment and .approval. Serialized child payloads still need parsing. With root mode, the same paths start at .messageData and require no FEEL input.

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

1. The start and catch events persist the incoming envelope in separate messageData slots. The payment ID correlates callbacks. The workflow waits for both events before scheduling Transform. The transformer never waits or queries for messages.
2. AbstractJobHandler restores tracing and delegates input selection to readInput. The default still requires a workerInput object. DataTransformerWorker selects WORKFLOW_STATE only by its task header. A missing header means MAPPED_INPUT. Unknown modes fail.
3. The transformer reads the activation JSON and retains workflowContext, messageData, workerOutputData and decisions when present. Unrelated roots and task locals are excluded. There is no extra wrapper. workflowContext currently contains traceContext. The business payment ID lives in the message.
4. WorkflowMapping resolves the three inline headers, compiles JSLT with imports disabled and applies it. A let binding is local to this evaluation. It writes no process variables. The helper parses only selected serialized payloads, preserving ordinary strings such as account numbers.
5. The worker completes with result.transformation.transformedPayload. The BPMN output mapping persists one named entry. Notify receives only its notification string. Use distinct output targets for parallel branches and a join before reading both. Concurrent writes to the same target still conflict.

## Configure Camunda Modeler

Open [payment-events.bpmn](../processes/payment-events.bpmn) and select Transform. Use a service task with job type `data-transformer`. Remove the input mapping on this task only. Set these static task headers.

| Header | Value |
|---|---|
| workerOutputName | transformation |
| inputMode | WORKFLOW_STATE |
| mappingName | payment-settlement |
| mappingVersion | 1 |
| mappingExpression | Paste the full contents of [settlement.jslt](../examples/transformer/settlement.jslt) as plain text |

Do not prefix JSLT with an equals sign. The BPMN stores the expression inline. The .jslt file is a readable copy, so editing it alone does not change a deployment. The test compares the two. In raw XML, escape quotes as &amp;quot; and preserve line breaks with &amp;#10;.

| Location | FEEL source | Target |
|---|---|---|
| Approval catch output | `=incomingMessage` | messageData.paymentApproved |
| Settlement catch output | `=incomingMessage` | messageData.paymentSettled |
| Transform output | `=result.transformation` | workerOutputData.transformation |
| Notify input | `={ payload: workerOutputData.transformation.transformedPayload.notification }` | workerInput |

Keep the output alias aligned with the FEEL source. Deploy the worker update before starting instances of the new model. Old workers subscribed to the same job type would reject missing workerInput. Drain or upgrade them first.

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

**Two-message external validation.** Compare the [input](../examples/transformer/enrichment-input.json), [mapping](../examples/transformer/enrichment.jslt) and [expected output](../examples/transformer/enrichment-output.json). This is a standalone test fixture. To use it in a process, correlate a validationResponse event by payment ID and map its incomingMessage to messageData.validationResponse. Populate workerOutputData.customerLookup and decisions.requiresApproval before Transform. Use the same headers with mappingName set to enrichment, version 1 and the enrichment expression. This target has no notification field. Bind its consumer to the structured result. The example deliberately combines text and object payloads. The current starter sends text.

**Run locally without a broker** from the repository root.

```bash
./gradlew :DataTransformerWorker:test :StarterService:test
./gradlew clean test
```

RootMappingTest invokes the real handler with mocked Zeebe commands. It checks result-only completion, missing callbacks, namespace filtering and the BPMN expression. WorkflowContractTest checks the task mappings. These tests do not execute FEEL, message correlation or a deployed broker.

## Failure modes and production trade-offs

- Missing paths can silently omit fields in JSLT. Guard required values explicitly with error(). The enrichment example also checks payment ID equality. A false decision is valid. These examples check required fields, not full schemas or every possible business status.
- Missing headers in root mode, malformed selected JSON, JSLT errors and null results fail with zero retries. Inspect the mapping name/version and source paths. Correct instance data before retrying. A changed inline expression requires a new deployment and a plan for existing instances. A retry alone cannot update an old definition.
- The worker reads an activation snapshot. It currently fetches all visible variables and parses the job again in root mode. Removing an input mapping does not reduce network traffic. Measure payload sizes, allocation and compilation time before adding fetch filters or a bounded cache.
- Only trusted authors should deploy expressions. Filtering roots still exposes sensitive fields inside those roots. A mapping can deliberately copy them. Review target fields, avoid logging payloads and keep restricted workflows on narrow inputs. Disabled imports provide no CPU or memory isolation.
- Inline name and version are labels. The BPMN expression is authoritative. A future designer could bind versioned source and target schemas, preview against sample JSON, then publish an immutable mapping keyed by tenant, name and version. Preserve older inline definitions. Include expression identity in any inline cache key because labels can repeat.
