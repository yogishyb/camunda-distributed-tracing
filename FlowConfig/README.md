# Flow Config

GitHub-backed Spring Cloud Config Server. Serves versioned configuration from config-repository/. Run `./gradlew :FlowConfig:bootRun` and inspect http://localhost:8888/flow-gateway/local. Override Git URI and branch with FLOW_CONFIG_GIT_URI and FLOW_CONFIG_GIT_LABEL. Supply private Git credentials through environment properties, never committed files. Local-only binding; security is deferred. Restart clients to apply changes.
