# Process variables and worker contract

For the current payment workflow, use the [payment walkthrough](payment-initiation.md). The claim model below illustrates the input side. Its older output mapping still reads `workerOutputData.validation`. Use `workerResult.validation` as the completion source when adapting that model.

Follow one Kafka record through [CLAIM_VALIDATION_WF](../CamundaModeler/BPMN/claim-validation.bpmn). The examples use the same claim throughout. IDs, timestamps and trace values are illustrative.

## Process variable structure

The workflow uses four logical namespaces. They are separate Zeebe variables. The Java record `WorkflowVariables` describes the state. There is no outer variable called `WorkflowVariables`.

| Root | What belongs here | Who writes it |
|---|---|---|
| `workflowContext` | W3C trace context and optional originating profile identity | StarterService and the start event |
| `MESSAGES_DATA` | Original messages indexed by message name | Start and intermediate event output mappings |
| `workerOutputData` | Results indexed by worker output name | Service task output mappings |
| `decisions` | Derived values for gateways | A workflow mapping or future extractor |

### Claim state after successful validation


```json
{
  "workflowContext": {
    "inboundProfile": {"transport":"KAFKA","id":1,"name":"RECEIVE_CLAIM_PROFILE"},
    "traceContext": {
      "traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
      "tracestate": null
    }
  },
  "MESSAGES_DATA": {
    "CLAIM_RECEIVED_MESSAGE": {
      "messageId": "1:yogish-claim-received:0:3",
      "connectionProfileName": "RECEIVE_CLAIM_PROFILE",
      "messageVersion": 1,
      "sourceType": "KAFKA",
      "payload": "{\"claimId\":\"C001\",\"tenantId\":\"ACME\",\"revision\":2}",
      "headers": {},
      "sourceMetadata": {
        "cluster": "local",
        "topic": "yogish-claim-received",
        "partition": 0,
        "offset": 3,
        "keyBase64": null
      },
      "receivedAt": 1797749061.857317
    }
  },
  "workerOutputData": {
    "validation": {
      "valid": true,
      "schemaType": "JSON"
    }
  }
}
```

This is the business state a downstream task reads. The claim model creates `workerOutputData.validation` on completion. It does not initialize `decisions`, so that root is absent here. Other models initialize both maps with `={}`. A direct start can also retain its original input at process scope. Consumers should use the named message slot.

For a model that explicitly derives an approval flag, the additional variable could look like this:

```json
{
  "decisions": {
    "requiresApproval": true
  }
}
```

A gateway can then evaluate `=decisions.requiresApproval`. The validator does not generate this flag.

## 1. How the message gets there

The Kafka listener reads the active connection profile, resolves the process version and uses the selected message definition as the key. These are the variables sent with the create-instance command:

```json
{
  "workflowContext": {
    "inboundProfile": {"transport":"KAFKA","id":1,"name":"RECEIVE_CLAIM_PROFILE"},
    "traceContext": {
      "traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
      "tracestate": null
    }
  },
  "connectionProfileInboundMessage": {
    "CLAIM_RECEIVED_MESSAGE": {
      "messageId": "1:yogish-claim-received:0:3",
      "connectionProfileName": "RECEIVE_CLAIM_PROFILE",
      "messageVersion": 1,
      "sourceType": "KAFKA",
      "payload": "{\"claimId\":\"C001\",\"tenantId\":\"ACME\",\"revision\":2}",
      "headers": {},
      "sourceMetadata": {
        "cluster": "local",
        "topic": "yogish-claim-received",
        "partition": 0,
        "offset": 3,
        "keyBase64": null
      },
      "receivedAt": 1797749061.857317
    }
  }
}
```

HTTP and Kafka use the same named map. Each HTTP entry has a payload and attributes. The HTTP `attributes` object can carry typed metadata. Kafka uses `headers` and `sourceMetadata`. Neither transport needs a lookup header for this claim.

| Event | Output source | Target |
|---|---|---|
| Profile start, either transport | `=connectionProfileInboundMessage` | `MESSAGES_DATA` |
| Claim start | `=workflowContext` | `workflowContext` |
| Example HTTP approval catch | `=context merge([MESSAGES_DATA, connectionProfileInboundMessage])` | `MESSAGES_DATA` |

Use the whole-map assignment at the start. On a callback, a nested target keeps other messages. Reusing a key replaces that entry. The approval example belongs to [payment-events.bpmn](../CamundaModeler/BPMN/payment-events.bpmn). Kafka profiles currently start instances only.

## 2. Worker contract

The [shared handler](../common-library/src/main/java/com/yogish/camunda/common/worker/AbstractJobHandler.java) restores tracing and calls `doWork(input, context)`. Keep the following inputs distinct.

| Source | Example | Purpose |
|---|---|---|
| Job type | `data-validator` | Selects a subscribed worker |
| Task headers | `dmnTableName`, `workerOutputKeyName` | Static configuration in BPMN |
| Task-local variable | `workerConfig` | Dynamic input calculated with FEEL |
| Java `WorkerContext` | `tenantId`, `instanceKey`, `headers` | Zeebe job metadata passed separately |
| Process variable | `workflowContext.traceContext` | Trace propagation |

### Configure the Data Validator

Set job type `data-validator`, retries `3`, header `dmnTableName` to `claim-schema-registry` and header `workerOutputKeyName` to `validation`. Under **Inputs**, set the local variable to `workerConfig` and paste this FEEL expression.

```feel
={
  payloadToValidate: MESSAGES_DATA.CLAIM_RECEIVED_MESSAGE.payload,
  dmnLookupParameters: {
    claim: from json(payloadToValidate),
    lookup: {
      tenantId: claim.tenantId,
      revision: claim.revision
    }
  }.lookup
}
```

The shared handler reads this projection of the activated job:

```json
{
  "workflowContext": {
    "inboundProfile": {"transport":"KAFKA","id":1,"name":"RECEIVE_CLAIM_PROFILE"},
    "traceContext": {
      "traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
      "tracestate": null
    }
  },
  "workerConfig": {
    "payloadToValidate": "{\"claimId\":\"C001\",\"tenantId\":\"ACME\",\"revision\":2}",
    "dmnLookupParameters": {
      "tenantId": "ACME",
      "revision": 2
    }
  }
}
```

The Java validator receives the contents of `workerConfig` as `ValidatorConfig`. The FEEL expression parses the string once. Its temporary `claim` and `lookup` values stay inside the expression. The raw string remains intact for schema validation.

Only these fields go to the [claim DMN](../CamundaModeler/DMN/claim-schema-registry.dmn):

```json
{
  "tenantId": "ACME",
  "revision": 2
}
```

The business tenantId selects a rule. The job's Zeebe tenant determines where the decision runs. Keep revision numeric. The decision returns `schemaType` and `schema`.

## 3. Completion and output mapping

On success the worker returns `ValidationOutput(true, "JSON")`. The handler sends the following completion variables:

```json
{
  "workerResult": {
    "validation": {
      "valid": true,
      "schemaType": "JSON"
    }
  }
}
```

In Modeler, set **Outputs** to `=workerResult.validation` → `workerOutputData.validation`. A gateway can now evaluate `=workerOutputData.validation.valid`.

The header determines the key inside `workerResult`. The BPMN output determines where the value persists. A missing or blank alias falls back to a normalized job type and element ID. For example, `data-transformer` with element ID `B` produces `data_transformer_B`. Use unique targets for parallel branches.

## 4. Other workers

| Job type | Input | Output in the payment example |
|---|---|---|
| `data-validator` | `workerConfig.payloadToValidate` and `workerConfig.dmnLookupParameters` | `workerOutputData.validation.valid` and `schemaType` |
| `data-transformer` | Reads the activation JSON. See the [JSLT input scope](transformer.md). Requires headers `mappingName`, `mappingVersion` and `mappingExpression` | `workerOutputData.transformation.transformedPayload` |
| `mail-notification` | `workerConfig.to`, `subject` and `body` | `workerOutputData.notificationResult.status` equals `SIMULATED` after a real SMTP call |

The transformer executes JSLT. See the [mapping guide](transformer.md) and [multi-message JSON example](Camunda_Workflow_JSON_Structure.md).

## 5. Troubleshooting in Operate

- **Missing message** — check the exact case of `MESSAGES_DATA.CLAIM_RECEIVED_MESSAGE` and the profile's selected definition.
- **Null lookup values** — inspect the raw payload for top-level tenantId and revision. A Kafka header or HTTP attribute alone will not satisfy this mapping.
- **Missing result** — check the header alias, output source and target together. A failed validation does not produce the success result.
- **Retries** — permanent configuration or validation errors set retries to zero. Other exceptions during worker execution decrement the retry budget and request a five-second backoff.
