# Camunda 8 workflow JSON and ingestion contract

> **Version note** — Use the [payment initiation workflow](payment-initiation.md) for a current end-to-end example. Older settlement and claim models illustrate individual concepts. Check their output sources against `workerResult` before deployment. The transformer currently exposes `workerResult` instead of persisted `workerOutputData` to JSLT, so examples reading prior worker results need adaptation. The mail worker takes `to`, `subject` and `body` and calls SMTP.

**StarterService supplies the message. The BPMN event decides where to store it.** Each worker returns its own result, and a task output mapping places that result in the workflow.

This example follows payment PAY001 from ingestion through an external validation callback. The callback and decision values are illustrative. The repository’s payment-events example uses approval and settlement callbacks.

All StarterService routes send a named map under `connectionProfileInboundMessage`. A profile supplies the key. The start event copies that map to `MESSAGES_DATA`. See [manual starts](http-profiles.md#manual-starts-and-migration) for the reserved test key.

## 1. Start the workflow

An active HTTP profile resolves `messageName` from its linked definition. Manual starts omit that field. The example below shows the two Zeebe variables for a profile-based start. See [HTTP profiles](http-profiles.md) for request formats.

```json
{
  "workflowContext": {
    "traceContext": {
      "traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
      "tracestate": null
    }
  },
  "connectionProfileInboundMessage": {
    "paymentReceived": {
      "messageId": "MSG-001",
      "messageName": "paymentReceived",
      "contentType": "application/json",
      "payload": "{\"paymentId\":\"PAY001\",\"amount\":150000}",
      "attributes": {
        "clientCode": "CLIENT-A",
        "schemaId": "PAYMENT-V1",
        "paymentId": "PAY001"
      },
      "receivedAt": "2026-12-20T04:00:00Z"
    }
  }
}
```

The payload is serialized JSON. Its escaped quotes are intentional. The attributes are an object, so FEEL can read the payment ID without parsing the payload.

### Configure the start event in Modeler

Select the start event and add these entries under **Outputs**.

| FEEL source | Target |
|---|---|
| `=connectionProfileInboundMessage` | `MESSAGES_DATA` |
| `=workflowContext` | `workflowContext` |
| `={}` | `workerOutputData` |
| `={}` | `decisions` |

Use the name of the linked message definition as the key expected by downstream expressions, such as `paymentReceived` or `CLAIM_RECEIVED_MESSAGE`.

## 2. Receive an intermediate message

For this example, correlate the callback using `=MESSAGES_DATA.paymentReceived.attributes.paymentId`. The publisher supplies the matching key `PAY001` separately from the variables below.

```json
{
  "connectionProfileInboundMessage": {
    "validationResponse": {
      "messageId": "MSG-002",
      "messageName": "validationResponse",
      "contentType": "application/json",
      "payload": "{\"status\":\"APPROVED\",\"riskScore\":25}",
      "attributes": {
        "paymentId": "PAY001"
      },
      "receivedAt": "2026-12-20T04:01:00Z"
    }
  }
}
```

Configure only one output on the intermediate message catch event.

| FEEL source | Target |
|---|---|
| `=context merge([MESSAGES_DATA, connectionProfileInboundMessage])` | `MESSAGES_DATA` |

Reinitializing the other roots here would erase earlier results. Reusing a message slot replaces its previous value.

## 3. Inspect the four standard workflow roots

The example below shows the state after two messages and three workers. The current starter initializes `decisions` through the BPMN mapping as `{}`. The populated decision fields illustrate a future Variables Extractor.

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
      "messageId": "MSG-001",
      "messageName": "paymentReceived",
      "contentType": "application/json",
      "payload": "{\"paymentId\":\"PAY001\",\"amount\":150000}",
      "attributes": {
        "clientCode": "CLIENT-A",
        "schemaId": "PAYMENT-V1",
        "paymentId": "PAY001"
      },
      "receivedAt": "2026-12-20T04:00:00Z"
    },
    "validationResponse": {
      "messageId": "MSG-002",
      "messageName": "validationResponse",
      "contentType": "application/json",
      "payload": "{\"status\":\"APPROVED\",\"riskScore\":25}",
      "attributes": {
        "paymentId": "PAY001"
      },
      "receivedAt": "2026-12-20T04:01:00Z"
    }
  },
  "workerOutputData": {
    "validation": {
      "valid": true,
      "schemaType": "JSON"
    },
    "transformation": {
      "transformedPayload": {
        "transactionId": "PAY001",
        "amount": 150000,
        "validationStatus": "APPROVED",
        "riskScore": 25
      }
    },
    "notification": {
      "status": "SIMULATED"
    }
  },
  "decisions": {
    "highValuePayment": true,
    "requiresApproval": true,
    "riskCategory": "LOW"
  }
}
```

See the [claim process state and worker contract](worker-contract.md) for the exact validator input and result mappings.

## 4. Variable ownership

| Variable | Purpose | Writer |
|---|---|---|
| `workflowContext` | Original trace context | StarterService and start event |
| `MESSAGES_DATA` | Named inbound message envelopes | Start and catch event outputs |
| `workerOutputData` | Results keyed by worker output name | Service task output mappings |
| `decisions` | Derived values for gateways | Initialized at start, future extractor |
| `connectionProfileInboundMessage` | Input to an event | StarterService |
| `workerConfig` | Task-local configuration for workers such as the validator | Task input mapping |
| `workerResult` | Named worker completion result | Shared job handler |

Direct creation can leave `connectionProfileInboundMessage` at process scope. Downstream tasks should read the named slot. The transformer exposes only the four standard roots.

## 5. Combine the two messages in JSLT

Leave the transformer’s BPMN inputs empty. Use job type `data-transformer` and the following static task headers.

| Header | Example value |
|---|---|
| `mappingName` | `PaymentEnrichment` |
| `mappingVersion` | `1` |
| `workerOutputKeyName` | `transformation` |
| `mappingExpression` | Paste the complete expression below |

```jslt
def payload(value)
  if (is-string($value)) from-json($value) else $value

let payment = payload(.MESSAGES_DATA.paymentReceived.payload)
let validation = payload(.MESSAGES_DATA.validationResponse.payload)

if ($payment.paymentId == null or $payment.amount == null or
    $validation.status == null or $validation.riskScore == null or
    $payment.paymentId != .MESSAGES_DATA.validationResponse.attributes.paymentId)
  error("Missing or mismatched payment data")
else {
  "transactionId": $payment.paymentId,
  "amount": $payment.amount,
  "validationStatus": $validation.status,
  "riskScore": $validation.riskScore
}
```

Map `=workerResult.transformation` to `workerOutputData.transformation`. The worker wraps the JSLT output in `transformedPayload`. A downstream task reads `workerOutputData.transformation.transformedPayload`. Test both completion orders for parallel branches.

## 6. Verify the workflow

- After start, check the named message and original trace context.
- After the callback, check that both messages remain available and the trace parent is unchanged.
- After transformation, verify that the result contains PAY001, amount 150000, status APPROVED and risk score 25.
- Deploy updated models and starter together. Existing subscriptions expecting the older envelope need a migration plan.

[Repository contract](../design-discussion/contract.md)
