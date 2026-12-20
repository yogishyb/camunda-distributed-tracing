# HTTP connection profiles

StarterService applies Flyway migrations, including V2 for HTTP profiles, to PostgreSQL on startup. No business routes are seeded. Configure them once in [HTTP profiles](http://127.0.0.1:8080/start-service/#http). Kafka profiles use their existing listeners and database rows.

1. Create a **Message definition** with a name, version and JSON sample. For Zeebe messages the name must exactly match the BPMN subscription.
2. Choose **HTTP profiles → New profile**. Pick a URL-safe name, action and definition. For direct starts enter the BPMN process ID. Leave the version empty to use the latest deployment.
3. Save and activate. Each request resolves the active profile from PostgreSQL. Missing or inactive profiles return 404. A mismatched action returns 400.

Click a profile name to [inspect workflow instances and traces](kafka-inbound.md#profile-history-and-traces). Callback profiles publish to existing workflows and show only publication traces.

## Example profiles

| Profile name | HTTP action | Definition name | BPMN process ID |
|---|---|---|---|
| claims | Start process | CLAIM_RECEIVED_MESSAGE | CLAIM_VALIDATION_WF |
| start | Publish start message | paymentReceived | — |
| approval | Publish callback | paymentApproved | — |
| settlement | Publish callback | paymentSettled | — |

For the last three rows, deploy payment-events.bpmn and use the [message fixtures](../examples/payment-processor/requests/README.md). The URL suffix is the profile name. The names above reproduce the example URLs. Zeebe routes publications by subscription and correlation key. The action controls whether the publisher includes the initial trace context.

## Start a claim from a file

Deploy claim-validation.bpmn and claim-schema-registry.dmn and run DataValidatorWorker. From the repository root:

```bash
curl -i http://localhost:8080/start-service/ingestion/claims \
  -F 'payloadFile=@examples/payment-processor/claim.json;type=application/json'
```

The claim file contains `{"claimId":"C001","tenantId":"ACME","revision":2}`. The worker configuration reads the lookup fields from the payload. Revision must be numeric. You can also post this JSON directly to the profile without multipart attributes.

## Manual starts and migration

The existing /start and /start/file endpoints still accept a workflow ID and optional version for testing. They omit messageName from the inbound envelope. The single entry in `connectionProfileInboundMessage` uses the reserved key `@manual` for these profile-free tests. Set the start output target to `MESSAGES_DATA`. For models supporting both manual and profile starts, the claim example uses:

```feel
=if get value(connectionProfileInboundMessage, "@manual") != null
 then { CLAIM_RECEIVED_MESSAGE: get value(connectionProfileInboundMessage, "@manual") }
 else connectionProfileInboundMessage
```

Use `paymentReceived` in place of the claim key for the payment model. Profile-only models can map `=connectionProfileInboundMessage` directly. Redeploy the updated models before sending the new envelope. Drain or migrate outstanding instances and buffered callbacks. Callers never supply a Zeebe subscription name.

Before switching existing publishers, provision and activate their profiles. Old YAML values are no longer read. To keep the original demo URLs, use the profile names above. There is no fallback to an arbitrary subscription. The API and console are for local development only.
