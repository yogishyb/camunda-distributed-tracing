# Flow Studio

Design-time application hosted by Spring Boot using the shared FlowUI build. Initial scope: BPMN canvas, import/export, element names and Zeebe service-task job type/retries. No deployment, persistence, worker registry, DMN, or full Camunda properties panel yet.

Install dependencies in FlowUI with npm install, then run ./gradlew :FlowStudio:bootRun -PwithFlowUi from the root. Open http://localhost:8092/flow-studio/ui/. The context path can be overridden via Spring Boot configuration. Gateway remains unchanged. The existing Vite development proxy targets Gateway; use packaged Studio for now.

Verification pending: dependency resolution/lockfile, TypeScript and Gradle builds, browser import/export round trip, Camunda extension preservation and alternate context paths. This is an initial implementation, not a verified Camunda Modeler replacement.
