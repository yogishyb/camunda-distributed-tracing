package com.yogish.camunda.flowgateway.inbound;

import com.yogish.camunda.common.tracing.WorkflowTracing;
import com.yogish.camunda.flowgateway.inbound.RuntimeProfile.*;
import com.yogish.camunda.flowgateway.service.CorrelateMessageCommand;
import com.yogish.camunda.flowgateway.workflow.WorkflowEngine;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.context.Context;
import java.time.Duration;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

/** Single execution boundary for resolved Kafka, HTTP and profile upload messages. */
@Slf4j
@Service
public class RuntimeDispatcher {
    private final WorkflowEngine engine;
    private final WorkflowTracing tracing;
    private final GatewayMetrics metrics;

    public RuntimeDispatcher(WorkflowEngine engine, WorkflowTracing tracing) {
        this(engine,tracing,GatewayMetrics.standalone());
    }
    @org.springframework.beans.factory.annotation.Autowired
    RuntimeDispatcher(WorkflowEngine engine, WorkflowTracing tracing, GatewayMetrics metrics) {
        this.metrics=metrics;
        this.engine = engine;
        this.tracing = tracing;
    }

    public WorkflowEngine.StartResult start(RuntimeProfile profile, InboundEnvelope envelope, boolean isSimulation) {
        return start(profile, envelope, null, isSimulation);
    }

    WorkflowEngine.StartResult start(RuntimeProfile profile, InboundEnvelope envelope, String ingestionId, boolean simulation) {
        validate(profile, envelope,simulation );
        if (!(profile.action() instanceof DirectStart action))
            throw new IllegalArgumentException("Expected direct start action");

        if (envelope.source() == InboundEnvelope.Source.HTTP)
            return startWorkflow(profile, envelope, action, ingestionId);

        boolean upload = envelope.source() == InboundEnvelope.Source.MANUAL;
        var span = upload
                ? tracing.startSpan("profile.upload", SpanKind.INTERNAL, Context.current())
                : tracing.startSpan("kafka.receive", SpanKind.CONSUMER, tracing.extract(envelope.headers()));
        try (var scope = span.makeCurrent()) {
            span.setAttribute("inbound.profile", profile.name());
            span.setAttribute("inbound.transport", profile.ref().transport().name());
            span.setAttribute("inbound.source", envelope.source().name());
            var result = startWorkflow(profile, envelope, action, ingestionId);
            span.setAttribute("camunda.process.instance.key", Long.toString(result.instanceKey()));
            return result;
        } catch (RuntimeException error) {
            WorkflowTracing.recordFailure(span, error);
            throw error;
        } finally {
            span.end();
        }
    }

    public WorkflowEngine.MessageReceipt publish(RuntimeProfile profile, InboundEnvelope envelope,
                                                   String correlationKey, Duration ttl) {
        validate(profile, envelope, false);
        if (envelope.source() != InboundEnvelope.Source.HTTP)
            throw new IllegalArgumentException("Only HTTP messages can be published");
        if (correlationKey == null || correlationKey.isBlank() || ttl == null || ttl.isNegative())
            throw new IllegalArgumentException("Invalid correlation");
        ttl.toMillis(); // Check for overflow before sending anything.
        var command = new CorrelateMessageCommand(correlationKey, ttl,
                BpmnInboundVariables.httpMessage(profile.message().name(), envelope), profile.origin());
        return switch (profile.action()) {
            case MessageStart ignored -> engine.publishStartMessage(command);
            case Callback ignored -> engine.publishCallback(command);
            case DirectStart ignored -> throw new IllegalArgumentException("Expected message action");
        };
    }

    private WorkflowEngine.StartResult startWorkflow(RuntimeProfile profile, InboundEnvelope envelope, DirectStart action, String ingestionId) {
        long start=System.nanoTime();
        String source=envelope.source().name().toLowerCase(java.util.Locale.ROOT);
        String outcome="failed";
        try {
            var result = engine.start(action.workflow(), action.versionSelector(), profile.origin(),
                    context -> BpmnInboundVariables.directStart(profile, envelope, context, ingestionId));
            log.info("Instance {} created for flow {} ({} profile {})",
                    result.instanceKey(), result.workflowName(), profile.ref().transport(), profile.id());
            outcome="accepted";
            return result;
        } finally { metrics.dispatch(source,outcome,System.nanoTime()-start); }
    }

    private static void validate(RuntimeProfile profile, InboundEnvelope envelope, boolean isSimulation) {
        if (!isSimulation && !profile.active()) throw new IllegalArgumentException("Profile inactive");
        if (envelope.source() == InboundEnvelope.Source.KAFKA) {
            if (!(profile.source() instanceof KafkaSource source)
                    || !source.cluster().equals(envelope.sourceMetadata().cluster())
                    || !source.topic().equals(envelope.sourceMetadata().topic()))
                throw new IllegalArgumentException("Kafka message does not match profile source");
        } else if (envelope.source() == InboundEnvelope.Source.HTTP && !(profile.source() instanceof HttpSource)) {
            throw new IllegalArgumentException("HTTP message does not match profile source");
        }
    }
}
