# Flow UI

Single React/TypeScript/Vite application with MUI and TanStack Query. Gateway is the first lazy-loaded application; other applications will be registered when implemented. Each host provides /ui/config using its actual servlet context path. Relative Vite assets allow the same build to be mounted under different contexts.

## Local build

Requires Node 22.12+ and npm. Run npm install in FlowUI, then from the repository root run ./gradlew :FlowGateway:bootJar -PwithFlowUi. Open the configured Gateway context followed by /ui/ (trailing slash required). Existing root console remains available. The optional flag avoids changing existing Java-only builds. For development run npm run dev in FlowUI; the proxy assumes Gateway at localhost:8080/flow-gateway and may need adjustment for local configuration.

## Initial scope

Kafka and HTTP profile listing and activation, Kafka ingestion/failure ledger with cursor pagination and record/receipt details. Existing API contracts are unchanged. Legacy console remains the path for profile creation, message definitions, uploads and workflow instance history. Manual resolution and recovery policy editing are intentionally not exposed yet. No raw source bytes are exposed by the ledger API. Kafka status is local to the receiving pod. Authentication remains a future backend requirement.

## Verification pending

Generate and commit npm lockfile, run TypeScript/Vite build, Gradle tests and packaged UI smoke tests under at least two context paths. Test local listener actions, pagination, failure details and HTTP errors against a live Gateway. Do not treat this initial branch as production-ready.
