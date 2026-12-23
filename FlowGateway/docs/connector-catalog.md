# Gateway connector catalog and dynamic profile forms

## Local-first scope

Gateway owns profile creation and runtime activation during local product development. Studio, Manager, Deploy and FlowConfig are not required. This increment covers Kafka and HTTP, not new broker support. New provider IDs only appear in the catalog after the associated runtime adapter and profile APIs exist.

## API and form contract

`GET /api/inbound/connectors` lists provider ID, label and protocol. `GET /api/inbound/connectors/{provider}/schema` returns:

- Provider metadata and a relative legacy create path (`profiles` or `http`).
- `namePattern`, when required by the provider.
- `workflowRequiredWhen` (null means always required). HTTP DIRECT requires a workflow; MESSAGE_START and CALLBACK do not.
- Ordered provider fields with name, label, TEXT/INTEGER/SELECT type, required flag, default value, numeric/length bounds, static options, or a supported discovery source. Discovery can depend on another field.

Kafka uses configured cluster aliases, discovered topics, suggested consumer groups and bounded concurrency (1–64). The catalog never returns broker credentials or profile values; existing discovery behavior is unchanged. Switching providers resets the form, and changing a cluster clears dependent topic/group values. Invalid or stale discovered selections block submission.

FlowUI serializes the metadata fields and common name/message/workflow binding into the existing typed Kafka or HTTP creation request, so there is no database migration or change to existing APIs. Schema metadata is a UI hint, not a security boundary: existing server-side DTO and service validation remain authoritative, including actual Kafka topic discovery and HTTP workflow-binding checks. New profiles remain inactive. Message definition creation remains available in the same dialog.

## Adding providers

1. Add a typed configuration, authoritative validation, credential handling and persistence.
2. Implement provider-specific intake lifecycle, acknowledgement and identity. Reuse common dispatch and reconciliation without weakening current delivery guarantees.
3. Add an adapter schema to the catalog and any required discovery handlers. Use generic TEXT, INTEGER and SELECT fields where possible; extend the schema and renderer for credential references, conditional visibility and additional types when implemented.
4. Test validation, profile creation/activation, failure recovery and redelivery before advertising the provider.

Next: IBM MQ / Jakarta JMS (queues, transacted sessions, explicit activation and broker-specific receipt identity). Generic create/update API, connectivity test, inactive-edit/clone, secret references and other providers are follow-up work. This increment does not present placeholder or nonfunctional connector options.

## Verification

- Frontend unit tests cover legacy payload formats, bounds, dependent resets and metadata-defined unknown fields.
- Catalog MVC tests cover supported providers, field metadata and unknown-provider rejection.
- Existing Kafka and HTTP APIs and BPMN contracts are unchanged.
