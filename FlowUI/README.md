# Flow UI

Gateway and Studio share one React, TypeScript and Vite project. The URL selects the workspace. Axios handles HTTP requests and TanStack Query manages cached data.

## Run React independently

Use Node.js 22.12+ and npm. From the repository root, run the following commands. Install dependencies on first checkout and whenever the lockfile changes.

```bash
cd FlowUI
npm ci
npm run dev
```

Open the [local launcher](http://localhost:5173/). You can use both workspaces in separate tabs. Vite serves the React app and updates it as you edit. No Spring Boot rebuild is needed for frontend changes.

| Workspace | Vite URL | Backend target |
| --- | --- | --- |
| Gateway | [Connections](http://localhost:5173/flow-gateway) | `http://127.0.0.1:8081` |
| Studio | [BPMN editor](http://localhost:5173/flow-studio/ui/) | `http://127.0.0.1:8092` |

Start only the backend you need in a separate terminal at the repository root. Each command stays running.

```bash
./gradlew :FlowGateway:bootRun -PwithFlowUi=false
```

```bash
./gradlew :FlowStudio:bootRun -PwithFlowUi=false
```

Gateway needs [PostgreSQL](../FlowGateway/README.md#run-locally). Studio's editor can run without the Studio backend, but the worker catalog needs it. The launcher and frontend can start without either server.

Vite serves the Gateway UI at `/flow-gateway` and proxies [Gateway profiles](http://localhost:5173/flow-gateway/api/inbound/profiles) to the matching Gateway servlet API path. The legacy console is available at `/flow-gateway/legacy/`. [Studio workers](http://localhost:5173/flow-studio/api/workers) still go to Studio. The [development context map](src/core/devApps.ts) defines the paths and defaults. To change a backend origin, set `FLOW_GATEWAY_TARGET` or `FLOW_STUDIO_TARGET` before starting Vite. For example, run `FLOW_GATEWAY_TARGET=http://127.0.0.1:8181 npm run dev` to use port 8181. Keep context paths out of the target URLs.

## Spring Boot packaging

Gradle automatically builds and packages the UI for Gateway and Studio when the local Vite package is installed. This includes Gradle builds triggered by IntelliJ. Without Vite, ordinary Gradle builds stay Java-only. Use `-PwithFlowUi` to require the frontend or `-PwithFlowUi=false` to skip it on ordinary builds.

The packaged app reads its configuration from the host's relative `./config` endpoint. Open [Gateway](http://localhost:8081/flow-gateway/ui/) or [Studio](http://localhost:8092/flow-studio/ui/) with the trailing slash. Hash routes preserve filters and detail links across reloads.

## Gateway features

The [redesign plan](../docs/flow-gateway-ui-plan.md) describes the rollout. Connections combines Kafka and HTTP with search, filters, pagination and per-connection details. Kafka listener status and actions apply to the receiving pod. Messages supports creating definitions and inspecting JSON samples. Instances shows per-connection workflow history. Monitoring shows the Kafka ingestion ledger, failures and receipts.

The legacy console remains available for uploads. Recovery policies can be edited under an inactive Kafka connection’s Recovery policy tab. The form reads server limits, validates timing, and locks identity after the first ingestion (the backend enforces these rules). Reset restores default timing while preserving a locked identity; save is explicit. Manual resolution remains planned. Use the console only in trusted environments.

## Verification

Run `npm test` for the proxy regression test using temporary local backends. Run `npm run build` for type checking and the production bundle. For a browser smoke test, open both workspaces, reload a connection detail link and confirm that Studio renders the BPMN canvas and retrieves the worker catalog.
