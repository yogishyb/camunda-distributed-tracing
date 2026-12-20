# HTTP connection profiles

StarterService applies Flyway V2 to PostgreSQL on startup. No business routes are seeded. Configure them once in [HTTP profiles](http://127.0.0.1:8080/start-service/#http). Kafka profiles use their existing listeners and database rows.

1. Create a **Message definition** with a name, version and JSON sample. For Zeebe messages the name must exactly match the BPMN subscription.
2. Choose **HTTP profiles → New profile**. Pick a URL-safe name, action and definition. For direct starts enter the BPMN process ID. Leave the version empty to use the latest deployment.
3. Save and activate. Each request resolves the active profile from PostgreSQL. Missing or inactive profiles return 404. A mismatched action returns 400.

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
  -F 'attributes={"tenantId":"ACME","revision":2}' \
  -F 'payloadFile=@examples/payment-processor/claim.json;type=application/json'
```

The file contains only business data. The optional attributes field defaults to an empty object. Keep revision numeric for this DMN. A direct profile also accepts an application/json body as the raw business payload with no attributes. Use multipart when a validator requires metadata.

## Manual starts and migration

The existing /start and /start/file endpoints still accept a workflow ID and optional version for testing. They omit messageName from the inbound envelope. The start event maps ingestionMessage to its own MESSAGES_DATA key. Callers never supply a Zeebe subscription name.

Before switching existing publishers, provision and activate their profiles. Old YAML values are no longer read. To keep the original demo URLs, use the profile names above. There is no fallback to an arbitrary subscription. The API and console are for local development only.
