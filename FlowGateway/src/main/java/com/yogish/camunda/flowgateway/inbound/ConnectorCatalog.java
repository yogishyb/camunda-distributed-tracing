package com.yogish.camunda.flowgateway.inbound;

import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Metadata for connectors that have a working runtime adapter. No profile values,
 * credentials or broker addresses are returned by this catalog.
 */
final class ConnectorCatalog {
    enum FieldType { TEXT, INTEGER, SELECT }
    enum Source { KAFKA_CLUSTERS, KAFKA_TOPICS, KAFKA_GROUPS }

    record Provider(String id, String label, String protocol) {}
    record Option(String value, String label) {}
    record Field(String name, String label, FieldType type, boolean required,
                 String defaultValue, Integer min, Integer max, Integer maxLength,
                 Source source, String dependsOn, List<Option> options) {}
    /** Null condition means a workflow is always required. */
    record WorkflowCondition(String field, String value) {}
    record Schema(Provider provider, String createPath, String namePattern,
                  WorkflowCondition workflowRequiredWhen, List<Field> fields) {}

    private static final Provider KAFKA = new Provider("kafka", "Apache Kafka", "Kafka");
    private static final Provider HTTP = new Provider("http", "HTTP / REST", "HTTP");
    private static final Schema KAFKA_SCHEMA = new Schema(KAFKA, "profiles", null, null, List.of(
            new Field("cluster", "Kafka cluster", FieldType.SELECT, true, null, null, null,
                    null, Source.KAFKA_CLUSTERS, null, List.of()),
            new Field("topic", "Topic", FieldType.SELECT, true, null, null, null,
                    249, Source.KAFKA_TOPICS, "cluster", List.of()),
            new Field("groupId", "Consumer group", FieldType.TEXT, true, null, null, null,
                    200, Source.KAFKA_GROUPS, "cluster", List.of()),
            new Field("concurrency", "Consumers per pod", FieldType.INTEGER, true, "1", 1, 64,
                    null, null, null, List.of())
    ));
    private static final Schema HTTP_SCHEMA = new Schema(HTTP, "http", "[A-Za-z0-9_-]{1,100}",
            new WorkflowCondition("mode", "DIRECT"), List.of(
            new Field("mode", "Action", FieldType.SELECT, true, "DIRECT", null, null, null,
                    null, null, List.of(new Option("DIRECT", "Start process"),
                            new Option("MESSAGE_START", "Publish start message"),
                            new Option("CALLBACK", "Publish callback")))
    ));

    private static final Map<String, Schema> SCHEMAS = Map.of(KAFKA.id(), KAFKA_SCHEMA, HTTP.id(), HTTP_SCHEMA);

    List<Provider> providers() {
        return List.of(KAFKA, HTTP);
    }

    Optional<Schema> schema(String provider) {
        return Optional.ofNullable(SCHEMAS.get(provider));
    }
}
