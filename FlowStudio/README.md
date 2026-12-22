# Flow Studio

Design-time BPMN editor hosted by Spring Boot using the shared React FlowUI project. Supports BPMN modeling, XML import/export, element names, Zeebe service-task job types and retries, and a configurable worker catalog.

## 1. Prerequisites

- JDK 21 (JAVA_HOME configured).
- Node.js 22.12 or newer and npm.
- Git and the repository Gradle wrapper.
- Internet access for initial Maven and npm dependency downloads.

Camunda, Kafka, PostgreSQL, Flow Config and Docker are not required for the initial standalone design-time editor. Deployment and persistence are not implemented.

## 2. Start the application

Run from the repository root:

```bash
git checkout develop_flowplatform
git pull origin develop_flowplatform
cd FlowUI
npm install
cd ..
./gradlew :FlowStudio:bootRun -PwithFlowUi
```

On Windows use gradlew.bat instead of ./gradlew.

After installing the frontend dependencies, reload the Gradle project in IntelliJ IDEA. With Gradle handling builds, running `FlowStudioApplication` directly now includes the UI. You can also double-click **FlowStudio → Tasks → application → bootRunWithFlowUi**.

The -PwithFlowUi flag builds the shared frontend and packages it into the Spring Boot static resources. Keep the terminal running while using Studio. Stop with Ctrl+C.

## 3. URLs

| URL | Expected result |
|---|---|
| [http://localhost:8092/flow-studio/ui/](http://localhost:8092/flow-studio/ui/) | BPMN editor, toolbar and properties panel |
| [http://localhost:8092/flow-studio/ui/config](http://localhost:8092/flow-studio/ui/config) | Runtime JSON configuration with application=studio |
| [http://localhost:8092/flow-studio/api/workers](http://localhost:8092/flow-studio/api/workers) | JSON list of configured worker types |

Use the trailing slash on the UI URL. The bare context root is not the editor endpoint.

## 4. First smoke test

1. Open the UI URL. Expect a BPMN canvas with a start event and properties panel.
2. Add a service task using the modeling palette or context pad.
3. Select the service task. Enter a name and select a job type from the catalog: data-validator, data-transformer or mail-notification.
4. Set retries (default 3) and apply properties.
5. Export BPMN. Import the exported file and confirm the task properties are retained.

Export does not deploy a workflow or validate it against a live Camunda engine.

## 5. Build and run a standalone JAR

After npm install in FlowUI, run from the repository root:

```bash
./gradlew :FlowStudio:bootJar -PwithFlowUi
ls FlowStudio/build/libs/
```

Run the generated executable JAR with java -jar followed by its actual filename. Open the same UI URL.

## 6. Configuration

Default port 8092 and context path /flow-studio are configured in src/main/resources/application.yml. Spring Boot environment overrides include SERVER_PORT and SERVER_SERVLET_CONTEXT_PATH.

The worker catalog is configured under flow.studio.workers. Each entry has job-type, display-name and description. Changes require a Studio restart but not a frontend rebuild. Duplicate or blank entries fail startup. Custom and imported unknown job types remain editable. This is a design-time catalog, not live Zeebe worker discovery or a persistent registration API.

## 7. Troubleshooting

| Symptom | Check |
|---|---|
| npm or node not found | Install Node.js and verify node --version and npm --version. |
| UI returns 404 | Install the FlowUI dependencies, rebuild with Gradle and open /flow-studio/ui/ with the trailing slash. |
| Port 8092 already in use | Stop the conflicting process or override SERVER_PORT. |
| Catalog unavailable | Open /flow-studio/api/workers and inspect Studio logs. |
| Frontend development proxy opens Gateway | Use the [Studio development URL](http://localhost:5173/flow-studio/ui/) and check the [proxy configuration](../FlowUI/README.md#run-react-independently). |
| Build fails | Run npm run build inside FlowUI and inspect TypeScript or dependency errors. |

## 8. Verification and limitations

Run ./gradlew :FlowStudio:test for backend tests. Use the smoke test above to verify the browser import/export round trip. This is an initial implementation, not a verified Camunda Modeler replacement. Workflow persistence, deployment, DMN and the full Camunda properties panel are not implemented.

## Optional design library and release review

The BPMN editor remains standalone. To save draft revisions and prepare reviewable release manifests, start the [Flow Manager](../FlowManager/README.md) with its dedicated PostgreSQL database and enable Studio's local management bridge as documented there. Use **Design library** to save BPMN XML, message, connection and mapping JSON drafts and submit a pinned release manifest. Review approval does not deploy BPMN or update Gateway runtime configuration. Typed design editors, validation, authenticated review and release execution are follow-up work.
