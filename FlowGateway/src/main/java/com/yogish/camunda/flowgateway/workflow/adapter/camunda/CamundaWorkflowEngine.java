package com.yogish.camunda.flowgateway.workflow.adapter.camunda;

import com.yogish.camunda.common.model.WorkflowContext;
import com.yogish.camunda.common.model.InboundMessage;
import com.yogish.camunda.common.model.MessageStartVariables;
import com.yogish.camunda.common.model.MessageVariables;
import com.yogish.camunda.common.model.WorkflowContext.Origin;
import com.yogish.camunda.common.tracing.WorkflowTracing;
import com.yogish.camunda.flowgateway.inbound.ProfileInstances;
import com.yogish.camunda.flowgateway.error.GatewayException;
import io.camunda.client.api.response.ProcessInstanceEvent;
import com.yogish.camunda.flowgateway.service.InvalidWorkflowVersionException;
import com.yogish.camunda.flowgateway.service.CorrelateMessageCommand;
import com.yogish.camunda.flowgateway.workflow.WorkflowEngine;
import io.camunda.client.CamundaClient;
import io.camunda.client.api.response.PublishMessageResponse;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import java.util.function.Function;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import com.yogish.camunda.flowgateway.inbound.BpmnInboundVariables;
import org.springframework.stereotype.Service;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** The Camunda adapter for direct starts, message starts and callbacks. */
@Service
public class CamundaWorkflowEngine implements WorkflowEngine {
    private static final Logger log = LoggerFactory.getLogger(CamundaWorkflowEngine.class);

    private final CamundaClient client;
    private final WorkflowTracing tracing;
    private final ProfileInstances history;
    private final long dispatchTimeoutMs;

    public CamundaWorkflowEngine(CamundaClient client, WorkflowTracing tracing, ProfileInstances history) {
        this(client,tracing,history,30000);
    }

    @Autowired
    public CamundaWorkflowEngine(CamundaClient client, WorkflowTracing tracing, ProfileInstances history,
                                 @Value("${inbound.recovery.dispatch-timeout-ms:30000}") long dispatchTimeoutMs) {
        this.client = client;
        this.tracing = tracing;
        this.history = history;
        this.dispatchTimeoutMs=dispatchTimeoutMs;
    }

    @Override
    public StartResult start(String workflow, String version, Origin origin,
                        Function<WorkflowContext, ?> variables) {
        return tracing.inSpan("camunda.workflow.start", SpanKind.CLIENT, () -> {
            Span span = Span.current();
            String processId = workflow.strip();
            span.setAttribute("camunda.process.id", processId);
            tagProfile(origin);
            Integer requestedVersion = resolveVersion(version);
            var context = tracing.createWorkflowContext().withOrigin(origin);
            Object payload = variables.apply(context);
            ProcessInstanceEvent instance;
            try {
                var command = client.newCreateInstanceCommand().bpmnProcessId(processId);
                var selected = requestedVersion == null ? command.latestVersion() : command.version(requestedVersion);
                var prepared=selected.variables(payload);
                instance = (payload instanceof BpmnInboundVariables.ProfileStart start && start.flowIngestionId()!=null
                        || payload instanceof BpmnInboundVariables.HttpStart)
                        ? prepared.requestTimeout(Duration.ofMillis(dispatchTimeoutMs)).send().join(dispatchTimeoutMs,TimeUnit.MILLISECONDS)
                        : prepared.send().join();
            } catch (RuntimeException failure) {
                var classified = GatewayException.camunda(failure);
                log.warn("Camunda workflow command failed: code={} processId={} requestedVersion={} detail={} causeType={}. Check that the workflow is deployed and the process ID, version, and command configuration match.",
                        classified.code(), processId, version == null ? "LATEST" : version,
                        classified.detail(), failure.getClass().getSimpleName());
                throw classified;
            }
            long key = instance.getProcessInstanceKey();
            span.setAttribute("camunda.process.instance.key", Long.toString(key));
            span.setAttribute("camunda.process.version", instance.getVersion());
            history.record(origin, key);
            return new StartResult(key, instance.getBpmnProcessId(), instance.getVersion());
        });
    }

    private static Integer resolveVersion(String value) {
        if (value == null || value.isBlank() || "LATEST".equalsIgnoreCase(value.strip())) return null;
        try {
            int version = Integer.parseInt(value.strip());
            if (version > 0) return version;
        } catch (NumberFormatException ignored) {
            // Reject malformed or out-of-range versions consistently.
        }
        throw new InvalidWorkflowVersionException();
    }

    private static void tagProfile(Origin origin) {
        if (origin != null) {
            Span.current().setAttribute("inbound.profile", origin.name());
            Span.current().setAttribute("inbound.transport", origin.transport());
        }
    }

    @Override
    public MessageReceipt publishCallback(CorrelateMessageCommand command) {
        return tracing.inSpan("camunda.message.publish", SpanKind.PRODUCER,
                () -> publish(command, new MessageVariables(command.incomingMessage())));
    }

    @Override
    public MessageReceipt publishStartMessage(CorrelateMessageCommand command) {
        return tracing.inSpan("camunda.message.start", SpanKind.PRODUCER,
                () -> publish(command, new MessageStartVariables(command.incomingMessage(), tracing.createWorkflowContext().withOrigin(command.origin()))));
    }

    private MessageReceipt publish(CorrelateMessageCommand command, Object variables) {
        tagProfile(command.origin());
        InboundMessage message = command.incomingMessage();
        PublishMessageResponse response;
        try {
            response = client.newPublishMessageCommand()
                    .messageName(message.messageName())
                    .correlationKey(command.correlationKey())
                    .messageId(message.messageId())
                    .timeToLive(command.timeToLive())
                    .variables(variables)
                    .send().join();
        } catch (RuntimeException failure) {
            var classified = GatewayException.camunda(failure);
            log.warn("Camunda message command failed: code={} messageName={} detail={} causeType={}. Check the deployed message start or callback configuration and correlation key.",
                    classified.code(), message.messageName(), classified.detail(), failure.getClass().getSimpleName());
            throw classified;
        }
        return new MessageReceipt(message.messageId(), response.getMessageKey());
    }

}
