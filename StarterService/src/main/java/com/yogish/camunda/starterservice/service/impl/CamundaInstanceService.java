package com.yogish.camunda.starterservice.service.impl;

import com.yogish.camunda.starterservice.inbound.ProfileInstances;
import com.yogish.camunda.common.model.InboundMessage;
import com.yogish.camunda.common.model.WorkflowContext.Origin;
import com.yogish.camunda.common.model.MessageStartVariables;
import com.yogish.camunda.common.model.MessageVariables;
import com.yogish.camunda.common.tracing.WorkflowTracing;
import com.yogish.camunda.starterservice.dto.response.InstanceStartResponseDto;
import com.yogish.camunda.starterservice.dto.response.MessagePublishedResponse;
import com.yogish.camunda.starterservice.service.CorrelateMessageCommand;
import com.yogish.camunda.starterservice.service.InstanceService;
import com.yogish.camunda.starterservice.service.InvalidWorkflowVersionException;
import com.yogish.camunda.starterservice.service.StartInstanceCommand;
import io.camunda.client.CamundaClient;
import io.camunda.client.api.command.CreateProcessInstanceCommandStep1.CreateProcessInstanceCommandStep2;
import io.camunda.client.api.command.CreateProcessInstanceCommandStep1.CreateProcessInstanceCommandStep3;
import io.camunda.client.api.response.ProcessInstanceEvent;
import io.camunda.client.api.response.PublishMessageResponse;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import org.springframework.stereotype.Service;

@Service
public class CamundaInstanceService implements InstanceService {
    private final CamundaClient client;
    private final WorkflowTracing tracing;
    private final ProfileInstances history;

    public CamundaInstanceService(CamundaClient client, WorkflowTracing tracing, ProfileInstances history) {
        this.history = history;
        this.client = client;
        this.tracing = tracing;
    }

    @Override
    public InstanceStartResponseDto startInstance(StartInstanceCommand request) {
        return tracing.inSpan("camunda.workflow.start", SpanKind.CLIENT, () -> createInstance(request));
    }

    private static void tagProfile(Origin origin) {
        if (origin != null) {
            Span.current().setAttribute("inbound.profile", origin.name());
            Span.current().setAttribute("inbound.transport", origin.transport());
        }
    }

    private InstanceStartResponseDto createInstance(StartInstanceCommand request) {
        tagProfile(request.origin());
        Span span = Span.current();
        span.setAttribute("camunda.process.id", request.workflowName());
        String version = request.workflowVersion();
        CreateProcessInstanceCommandStep2 command = client.newCreateInstanceCommand().bpmnProcessId(request.workflowName().strip());
        CreateProcessInstanceCommandStep3 selected = version == null || version.isBlank() || "LATEST".equalsIgnoreCase(version.strip())
                ? command.latestVersion() : command.version(parseVersion(version));
        MessageStartVariables variables = new MessageStartVariables(request.incomingMessage(), tracing.createWorkflowContext().withOrigin(request.origin()));
        ProcessInstanceEvent instance = selected.variables(variables).send().join();
        span.setAttribute("camunda.process.instance.key", Long.toString(instance.getProcessInstanceKey()));
        history.record(request.origin(), instance.getProcessInstanceKey());
        span.setAttribute("camunda.process.version", instance.getVersion());
        return new InstanceStartResponseDto(Long.toString(instance.getProcessInstanceKey()),
                instance.getBpmnProcessId(), instance.getVersion());
    }

    @Override
    public MessagePublishedResponse publishMessage(CorrelateMessageCommand command) {
        return tracing.inSpan("camunda.message.publish", SpanKind.PRODUCER,
                () -> publish(command, new MessageVariables(command.incomingMessage())));
    }

    @Override
    public MessagePublishedResponse publishStartMessage(CorrelateMessageCommand command) {
        return tracing.inSpan("camunda.message.start", SpanKind.PRODUCER,
                () -> publish(command, new MessageStartVariables(command.incomingMessage(), tracing.createWorkflowContext().withOrigin(command.origin()))));
    }

    private MessagePublishedResponse publish(CorrelateMessageCommand command, Object variables) {
        tagProfile(command.origin());
        InboundMessage message = command.incomingMessage();
        PublishMessageResponse response = client.newPublishMessageCommand()
                .messageName(message.messageName())
                .correlationKey(command.correlationKey())
                .messageId(message.messageId())
                .timeToLive(command.timeToLive())
                .variables(variables)
                .send().join();
        return new MessagePublishedResponse(message.messageId(), Long.toString(response.getMessageKey()));
    }

    private static int parseVersion(String value) {
        try {
            int version = Integer.parseInt(value.strip());
            if (version > 0) {
                return version;
            }
        } catch (NumberFormatException ignored) {
            // Report malformed and out-of-range versions as the same client error.
        }
        throw new InvalidWorkflowVersionException();
    }
}
