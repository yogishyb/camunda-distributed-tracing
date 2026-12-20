# End-to-end test scenarios

> **Version note** — Use the [payment initiation workflow](../../../docs/payment-initiation.md) for a current end-to-end example. Older settlement and claim models illustrate individual concepts. Check their output sources against `workerResult` before deployment. The transformer currently exposes `workerResult` instead of persisted `workerOutputData` to JSLT, so examples reading prior worker results need adaptation. The mail worker takes `to`, `subject` and `body` and calls SMTP.

These files are HTTP request envelopes. For multipart uploads, use the [business file examples](../../../README.md#start-from-a-business-file).

From the repository root, start the local infrastructure and four services as described in the [project guide](../../../README.md). Deploy the four BPMN files in processes and both DMN files in examples/payment-processor using Camunda Modeler. These commands target the local Spring profile. No sample deploys itself.

```bash
base=http://localhost:8080/start-service
fixtures=examples/payment-processor/requests
post_fixture() {
  curl -i -sS -H 'Content-Type: application/json' --data-binary "@$fixtures/$2.json" "$base/$1"
}
post_fixture start start
post_fixture start claim
post_fixture start parallel
post_fixture start unknown-schema
```

| Request | Expected result in Operate |
|---|---|
| start.json | data-processing completes. Check paymentReceived, validation.valid, transformation.transformedPayload and notification.status SIMULATED. |
| claim.json | CLAIM_VALIDATION_WF reads ACME and numeric revision 2 from the payload. Validation succeeds. |
| parallel.json | After the join, workerOutputData contains validation, first and data_transformer_B. A uses an alias, B uses the fallback. Run several times and check both orders. |
| unknown-schema.json | Starter returns an ID, then validation opens an incident with zero retries. |

For each direct start, compare X-Trace-Id against Jaeger and instanceId against Operate. Check that decisions remains empty and that result and workerConfig are absent from root state.

## Message start and two intermediate messages

First create and activate the [three example message profiles](../../../docs/http-profiles.md#example-profiles) named start, approval and settlement.

```bash
post_fixture messages/start message-start
# Wait until payment-events is waiting for paymentApproved.
post_fixture messages/approval wrong-key
# Verify the instance still waits, then continue.
post_fixture messages/approval approval
post_fixture messages/settlement settlement
```

Expect HTTP 202 acknowledgements with message keys. Search Operate for payment-events. Wrong-key uses TTL zero and cannot match PAY-000001. After approval and settlement check that all three MESSAGES_DATA entries survive and no connectionProfileInboundMessage is left at root. The original workflowContext.traceContext.traceparent should remain unchanged across both events. Message start and callbacks each return their own trace ID. Look up the start trace for downstream job spans. The mocked notification finishes the process.

For another run, choose fresh message IDs and a fresh payment identifier. Update the start attributes.paymentId and all matching correlationKey fields together. The example uses a two-minute buffer. Publishing a callback early tests buffering.

## Invalid input and recovery

```bash
for file in malformed-payment invalid-payment; do
  curl -i -sS "$base/start/file" -F workflowName=data-processing \
    -F 'attributes={"clientCode":"CLIENT-A","schemaId":"PAYMENT-V1"}' \
    -F "payloadFile=@examples/payment-processor/$file.json;type=application/json"
done
curl -i -sS "$base/messages/approval" -H 'Content-Type: application/json' \
  -d '{"correlationKey":"","ttlSeconds":-1,"incomingMessage":{"payload":"{}"}}'
```

The two files should give separate zero-retry incidents for syntax and schema violations. The invalid HTTP request should return 400 before publishing. Automated tests also cover retry budgets, absent mappings, trace scope cleanup, invalid versions and bad encodings. Real engine correlation, deployed DMN evaluation, span export and parallel completion ordering require the running stack.
