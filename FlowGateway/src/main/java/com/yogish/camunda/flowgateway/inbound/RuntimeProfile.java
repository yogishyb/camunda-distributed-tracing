package com.yogish.camunda.flowgateway.inbound;

import com.yogish.camunda.common.model.WorkflowContext.Origin;
import java.util.Objects;

/** Resolved runtime view of the existing Kafka and HTTP profile tables. */
public record RuntimeProfile(long id, String name, boolean active, Source source,
                             MessageBinding message, Action action) {
    public enum Transport { KAFKA, HTTP }

    /** Numeric IDs are unique only within a transport. */
    public record Ref(Transport transport, long id) {
        public Ref {
            Objects.requireNonNull(transport);
            if (id <= 0) throw new IllegalArgumentException("Invalid profile ID");
        }
    }

    public sealed interface Source permits KafkaSource, HttpSource {
        Transport transport();
    }

    public record KafkaSource(String cluster, String topic, String groupId) implements Source {
        public KafkaSource {
            Objects.requireNonNull(cluster);
            Objects.requireNonNull(topic);
            Objects.requireNonNull(groupId);
        }
        @Override public Transport transport() { return Transport.KAFKA; }
    }

    public record HttpSource() implements Source {
        @Override public Transport transport() { return Transport.HTTP; }
    }

    public record MessageBinding(String name, int version) {
        public MessageBinding {
            if (name == null || name.isBlank() || version <= 0)
                throw new IllegalArgumentException("Invalid message binding");
        }
    }

    public sealed interface Action permits DirectStart, MessageStart, Callback {}

    /** A null version means latest; a non-null version is explicitly pinned. */
    public record DirectStart(String workflow, Integer version) implements Action {
        public DirectStart {
            if (workflow == null || workflow.isBlank() || (version != null && version <= 0))
                throw new IllegalArgumentException("Invalid workflow binding");
        }
        public String versionSelector() { return version == null ? "LATEST" : version.toString(); }
    }

    public record MessageStart() implements Action {}
    public record Callback() implements Action {}

    public RuntimeProfile {
        if (id <= 0 || name == null || name.isBlank()) throw new IllegalArgumentException("Invalid profile");
        Objects.requireNonNull(source);
        Objects.requireNonNull(message);
        Objects.requireNonNull(action);
        if (source instanceof KafkaSource && !(action instanceof DirectStart))
            throw new IllegalArgumentException("Kafka profiles require a direct start");
    }

    public Ref ref() { return new Ref(source.transport(), id); }

    public Origin origin() { return new Origin(source.transport().name(), id, name); }
}
