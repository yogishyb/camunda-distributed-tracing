# Flow Manager

Initial management backend for Studio. Flow Designer persists immutable design revisions for workflow (BPMN XML in JSON), message, connection and mapping artifacts. Flow Deploy records release manifests pinned to exact revisions and a single approve/reject review decision. This is **not yet an engine deployment or runtime promotion service**. No Gateway database access, Camunda calls, listener changes, FlowConfig dependency or StarterService changes.

## Local startup

Use JDK 21, PostgreSQL and the existing Docker Compose infrastructure. Run from repository root:

```bash
docker compose -f Infrastructure/docker-compose.yml up -d profile-db
# First run only, after PostgreSQL is healthy:
docker compose -f Infrastructure/docker-compose.yml exec profile-db psql -U profiles -d postgres -c "CREATE DATABASE flow_manager OWNER profiles;"
./gradlew :FlowManager:bootRun
```

Manager binds to 127.0.0.1:8093 by default. Its Flyway schema belongs to the dedicated flow_manager database. Override FLOW_MANAGER_DB_URL, FLOW_MANAGER_DB_USER, FLOW_MANAGER_DB_PASSWORD, FLOW_MANAGER_PORT and FLOW_MANAGER_CONTEXT_PATH as needed.

In another terminal, enable the optional Studio bridge on localhost:

```bash
cd FlowUI
npm ci
cd ..
FLOW_STUDIO_MANAGEMENT_ENABLED=true SERVER_ADDRESS=127.0.0.1 ./gradlew :FlowStudio:bootRun -PwithFlowUi
```

Open http://localhost:8092/flow-studio/ui/ and select **Design library**. The standalone BPMN editor remains available even when Manager is stopped. FLOW_MANAGER_URL defaults to http://127.0.0.1:8093/flow-manager. The bridge is disabled by default and refuses to start unless Studio explicitly binds to 127.0.0.1 or ::1. Do not expose either development management API to untrusted users.

## Current API

| Method | Path |
|---|---|
| GET/POST | /api/design/artifacts |
| GET | /api/design/artifacts/{id}/revisions/{revision} |
| POST | /api/design/artifacts/{id}/revisions |
| GET/POST | /api/deployments |
| GET | /api/deployments/{id} |
| POST | /api/deployments/{id}/review |

All paths are relative to /flow-manager. Lists support limit (max 100) and offset. Draft updates require expectedRevision, reject stale writes and append immutable revisions. A release contains one existing revision per artifact. The UI requires inspection of the exact pinned revisions before approval. Approval/rejection requires a reason, is recorded once and does not execute the release. The environment is a label, not a deployment target. Draft JSON is structurally validated only; full design-reference, schema, mapping and BPMN semantic checks are pending. Keep credentials and secrets out of draft content.

## Verification and next steps

Run `./gradlew :FlowManager:test :FlowStudio:test` and `npm test && npm run build` from FlowUI. Integration tests exercise immutable revisions, stale-write conflicts, pinned manifests, one review transition and the fixed proxy paths. Full builds/live tests are not yet verified for this change.

Before adding actual deployment or retiring Gateway authoring, implement typed draft editors and reference validation, authenticated role-based review and audit, an immutable deployment manifest with dependency checks, explicit engine deployment and verified runtime publication with an idempotent release journal. A failed/uncertain deployment must not activate a profile or blindly retry an engine side effect. Existing Gateway creation APIs stay in place during migration.
