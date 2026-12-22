# Flow Config

GitHub-backed Spring Cloud Config Server. Serves Spring Boot application properties from `config-repository/` (server ports, database connectivity, Camunda endpoints, infrastructure aliases and observability settings). It has no connection-profile management or runtime database access.

Run `./gradlew :FlowConfig:bootRun` and inspect http://localhost:8888/flow-gateway/local. Override the Git URI and branch using `FLOW_CONFIG_GIT_URI` and `FLOW_CONFIG_GIT_LABEL`. Keep real credentials in environment variables or a secret store, not in Git.

Local-only binding is the development default. Restart clients to apply property changes; authentication and production security are deferred.
