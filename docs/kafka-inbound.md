# Kafka inbound connection profiles

A profile links a Kafka topic and consumer group to one versioned message definition and a manually deployed Camunda process ID. Profiles start new process instances. Use a **none start event**. The message name is a JSON key, independent of Zeebe message subscriptions.

## First run

1. From the repository root run `docker compose -f Infrastructure/docker-compose.yml up -d`. Wait for Kafka, PostgreSQL and Camunda to be ready. For a UI-only session use `docker compose -f Infrastructure/docker-compose.yml up -d profile-db kafka kafbat` and leave profiles inactive.
2. Deploy [kafka-intake.bpmn](../CamundaModeler/BPMN/kafka-intake.bpmn) from Modeler. This small process immediately ends so you can inspect completed instances in Operate without starting workers.
3. Run `./gradlew :StarterService:bootRun` with Java 21. The default local profile connects to PostgreSQL on port 5433. Flyway applies [V1](../StarterService/src/main/resources/db/migration/V1__inbound_profiles.sql) before profiles are restored. PostgreSQL is now required for StarterService.
4. In [Kafbat](http://localhost:8085) create topic `claims` with one partition and replication factor 1. Kafbat handles administration and publishing.
5. Open [Workflow console](http://127.0.0.1:8080/start-service/). Choose **Message definitions → New definition**. Name it `CLAIM_RECEIVED`, version 1, and enter `{"claimId":"C001"}` as the sample. Samples are documentation, not validators. Use synthetic data.
6. In **Connection profiles → New profile** choose the following values. Save and activate. Wait for **Listening**.

| Field | Example |
|---|---|
| Profile name | Claims intake |
| Kafka cluster | local |
| Topic | claims |
| Consumer group | claims-intake-v1 |
| Message definition | CLAIM_RECEIVED v1 |
| BPMN process ID | kafka-intake |
| Workflow version | Leave empty for latest, or enter a deployed positive version |

7. Publish `{"claimId":"C001"}` as UTF-8 text to claims in Kafbat. Optionally add a tenantId header containing ACME. In Operate, find the completed kafka-intake instance and inspect `MESSAGES_DATA.CLAIM_RECEIVED.payload`. Deactivate the profile to stop consumption. A record already in flight may finish.

## Validate a claim from Kafka

Deploy [claim-validation.bpmn](../CamundaModeler/BPMN/claim-validation.bpmn) with [claim-schema-registry.dmn](../CamundaModeler/DMN/claim-schema-registry.dmn). Start DataValidatorWorker. Use the profile message name `CLAIM_RECEIVED_MESSAGE`, process ID `CLAIM_VALIDATION_WF` and the new deployment version. Publish the [raw claim](../examples/payment-processor/claim.json) as the Kafka value without lookup headers.

```json
{"claimId":"C001","tenantId":"ACME","revision":2}
```

The input mapping parses the raw JSON once and selects only tenantId and revision for DMN lookup. The validator still receives the entire original string. The business tenantId selects a schema and does not set the Zeebe tenant. The sample decision expects ACME and numeric 2.

## Profile history and traces

Click a profile name in the Kafka or HTTP list. The dialog shows indexed process instances, newest first, including completed instances. Use **Load older** to continue through Camunda search results and **Refresh** to pick up new starts. A profile can be inactive while its history is still available.

| Action | Destination |
|---|---|
| View in Jaeger / Profile traces | StarterService traces filtered by inbound.profile over the last hour |
| Operate | Local instance detail page for the exact process instance key |
| Jaeger | Search by both `inbound.profile` and `camunda.process.instance.key` within 30 minutes either side of the instance start |

Flyway V3 creates `connection_profile_instance`. Kafka, profile uploads and direct HTTP starts record the transport, profile ID and instance key after Zeebe confirms creation. History pages read 25 keys from PostgreSQL and request only their indexed Camunda metadata. Unindexed or expired instances are omitted. No trace ID or process variables are fetched. Keep workflowContext for distributed tracing.

A database failure after creation is logged with the profile and key. Replaying a confirmed start could create a duplicate. For pre-migration or missed starts, restore known associations explicitly from verified records. For example, substitute the actual transport, profile ID and instance key in the following statement.

```sql
INSERT INTO connection_profile_instance(profile_type, profile_id, process_instance_key)
VALUES ('KAFKA', 1, 2251799813685712)
ON CONFLICT (process_instance_key) DO NOTHING;
```

HTTP message starts return only a publication key. Redeploy [payment-events.bpmn](../CamundaModeler/BPMN/payment-events.bpmn) or map `=workflowContext.inboundProfile.id` to `startHttpProfileId` on your HTTP message start event. History filters on this indexed field. The Jaeger link uses the sample's `data-validator-worker` span because the publisher has no instance key. Workflows without that worker can use profile-wide search. Callbacks signal existing instances.

### Profile-wide search

On **Kafka profiles** or **HTTP profiles**, select **View in Jaeger ↗** under a profile name. The new tab searches the local Jaeger UI on port 16686 for up to 20 traces from the last hour, filtered to `starter-service` and the exact `inbound.profile` name. Inactive profiles retain the link for reviewing earlier activity.

## Message contract

Example Zeebe start variables, with an illustrative trace and offset:

```json
{
  "workflowContext": {
    "traceContext": {
      "traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
      "tracestate": null
    }
  },
  "connectionProfileInboundMessage": {
    "CLAIM_RECEIVED": {
      "messageId": "1:claims:0:12",
      "connectionProfileName": "Claims intake",
      "messageVersion": 1,
      "sourceType": "KAFKA",
      "payload": "{\"claimId\":\"C001\"}",
      "headers": {"tenantId":"ACME"},
      "sourceMetadata": {
        "cluster":"local", "topic":"claims", "partition":0, "offset":12, "keyBase64":null
      },
      "receivedAt": "2026-12-20T05:00:00Z"
    }
  }
}
```

In Modeler configure these start outputs. The first assignment copies the entire dynamically keyed inbound object. A directly started instance may also retain the input variable at root scope.

| Source | Target |
|---|---|
| `=connectionProfileInboundMessage` | `MESSAGES_DATA` |
| `=workflowContext` | `workflowContext` |
| `={}` | `workerOutputData` |
| `={}` | `decisions` |

Kafka and HTTP workflows share the case-sensitive `MESSAGES_DATA` root. For Kafka, a JSLT example is `from-json(.MESSAGES_DATA.CLAIM_RECEIVED.payload).claimId`. Kafka headers are strings. Convert numeric values in FEEL for numeric DMN inputs. HTTP profiles use the same map. Check the selected message key and the transport-specific fields used by downstream tasks.

For a **sequential intermediate catch** carrying this same envelope, use `=context merge([MESSAGES_DATA, connectionProfileInboundMessage])` targeting `MESSAGES_DATA`. Direct assignment replaces the entire map. A merge preserves unrelated entries and replaces a repeated name as one unit. Do not initialize other namespaces again. For a known fixed name use a nested target such as `MESSAGES_DATA.APPROVAL` with source `=connectionProfileInboundMessage.APPROVAL`. Do not rely on read-modify-write merges across concurrent scopes. This release implements starts only.

## Runtime and operations

- The database stores the message name and version by reference. The Kafka listener reloads the active route for each record. Activation starts a Spring Kafka listener immediately. On restart, the service restores active profiles. Run one StarterService replica for this version. Coordinate multi-replica lifecycle separately.
- Cluster bootstrap addresses come from the server-side `inbound.clusters` map. The local broker is preconfigured. Override with `PROFILE_KAFKA_BOOTSTRAP` or register more plaintext clusters in application-local.yml and restart. Use `localhost:9092` from the host and `kafka:29092` inside Compose. Kafka Admin lists topics and suggests groups. A new group ID can be entered manually.
- One profile per cluster/topic/group. New groups start at the earliest retained record. Existing groups resume committed offsets. Different groups consume independent copies. Use a dedicated group per route.
- **Waiting** means no partition is assigned yet. **Retrying** indicates a failed delivery. **Stopped** means an enabled listener failed to start or stopped. Check the topic, group, database and deployed process version. Deactivate and reactivate to restart a stopped listener.
- Delivery is at least once. A failed start retries every five seconds and blocks progress on that listener. A crash after Zeebe accepts a start but before offset commit can produce duplicates. The profile ID, topic, partition and offset form a stable delivery ID for retries. Add durable deduplication before non-idempotent processing.
- The listener logs a warning and acknowledges Kafka tombstones (null values) without starting a workflow. Malformed UTF-8 and values larger than 256 KiB still block the listener until addressed. The last non-null header of a given name wins. Binary headers carry a base64: prefix. Do not send secrets in headers. Trace headers propagate the upstream trace.
- Local development only. The console has no authentication. Keep loopback bindings. Override credentials with PROFILE_DB_USER, PROFILE_DB_PASSWORD and PROFILE_DB_URL as appropriate. The bundled database initializes the profiles user. Docker volumes retain Kafka and PostgreSQL data.

## Verification

Run `./gradlew clean test` as a non-root user. InboundIntegrationTest runs Flyway twice, uses a real embedded PostgreSQL database and KRaft broker, injects a Zeebe start failure, checks retry and offset resumption, and exercises deactivation. The Zeebe client is mocked. Run the first-run exercise for broker-to-engine verification.
