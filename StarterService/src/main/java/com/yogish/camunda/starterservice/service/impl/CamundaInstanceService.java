package com.yogish.camunda.starterservice.service.impl;

import com.yogish.camunda.starterservice.dto.response.InstanceStartResponseDto;
import com.yogish.camunda.starterservice.service.InstanceService;
import com.yogish.camunda.starterservice.service.InvalidWorkflowVersionException;
import com.yogish.camunda.starterservice.service.StartInstanceCommand;
import com.yogish.camunda.common.tracing.WorkflowTracing;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import io.camunda.client.CamundaClient;
import io.camunda.client.api.command.CreateProcessInstanceCommandStep1.CreateProcessInstanceCommandStep2;
import io.camunda.client.api.command.CreateProcessInstanceCommandStep1.CreateProcessInstanceCommandStep3;
import io.camunda.client.api.response.ProcessInstanceEvent;
import java.util.Map;
import org.springframework.stereotype.Service;

@Service
public class CamundaInstanceService implements InstanceService {
    private final CamundaClient client;
    private final WorkflowTracing tracing;

    public CamundaInstanceService(CamundaClient client, WorkflowTracing tracing) {
        this.client = client;
        this.tracing = tracing;
    }

    @Override
    public InstanceStartResponseDto startInstance(StartInstanceCommand request) {
        return tracing.inSpan("camunda.workflow.start", SpanKind.CLIENT, () -> createInstance(request));
    }

    private InstanceStartResponseDto createInstance(StartInstanceCommand request) {
        Span span = Span.current();
        span.setAttribute("camunda.process.id", request.workflowName());
        String version = request.workflowVersion();
        CreateProcessInstanceCommandStep2 command = client.newCreateInstanceCommand().bpmnProcessId(request.workflowName().strip());
        CreateProcessInstanceCommandStep3 selected = version == null || version.isBlank() || "LATEST".equalsIgnoreCase(version.strip())
                ? command.latestVersion() : command.version(parseVersion(version));
        ProcessInstanceEvent instance = selected.variables(Map.of("payload", request.payload(),
                "clientCode", request.clientCode().strip(), "schemaId", request.schemaId().strip(),
                WorkflowTracing.WORKFLOW_CONTEXT, tracing.createWorkflowContext()))
                .send().join();
        span.setAttribute("camunda.process.instance.key", Long.toString(instance.getProcessInstanceKey()));
        span.setAttribute("camunda.process.version", instance.getVersion());
        return new InstanceStartResponseDto(Long.toString(instance.getProcessInstanceKey()),
                instance.getBpmnProcessId(), instance.getVersion());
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
