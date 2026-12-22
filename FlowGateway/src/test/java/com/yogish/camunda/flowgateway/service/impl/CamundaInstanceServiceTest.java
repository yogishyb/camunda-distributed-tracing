package com.yogish.camunda.flowgateway.service.impl;

import com.yogish.camunda.common.model.*;
import com.yogish.camunda.common.tracing.WorkflowTracing;
import com.yogish.camunda.flowgateway.dto.response.InstanceStartResponseDto;
import com.yogish.camunda.flowgateway.service.CorrelateMessageCommand;
import com.yogish.camunda.flowgateway.service.InvalidWorkflowVersionException;
import com.yogish.camunda.flowgateway.service.StartInstanceCommand;
import com.yogish.camunda.flowgateway.inbound.ProfileInstances;
import com.yogish.camunda.flowgateway.workflow.adapter.camunda.CamundaWorkflowEngine;
import io.camunda.client.CamundaClient;
import io.camunda.client.api.command.CreateProcessInstanceCommandStep1.CreateProcessInstanceCommandStep2;
import io.camunda.client.api.command.CreateProcessInstanceCommandStep1.CreateProcessInstanceCommandStep3;
import io.camunda.client.api.command.PublishMessageCommandStep1.PublishMessageCommandStep3;
import io.camunda.client.api.response.ProcessInstanceEvent;
import io.opentelemetry.api.OpenTelemetry;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class CamundaInstanceServiceTest {
    private final CamundaClient client = mock(CamundaClient.class, RETURNS_DEEP_STUBS);
    private final ProfileInstances history = mock(ProfileInstances.class);
    private final WorkflowTracing tracing = new WorkflowTracing(OpenTelemetry.noop());
    private final CamundaInstanceService service = new CamundaInstanceService(new CamundaWorkflowEngine(client, tracing, history));

    private final InboundMessage message = new InboundMessage("evt1", "approval", "application/json",
            "{}", Map.of(), Instant.EPOCH);

    private StartInstanceCommand request(String version) {
        return new StartInstanceCommand("data-processing", version, message);
    }

    @Test
    void publishesOnlyTemporaryMessageAndPreservesCorrelationSettings() {
        PublishMessageCommandStep3 step = client.newPublishMessageCommand().messageName("approval")
                .correlationKey("p1").messageId("evt1").timeToLive(Duration.ofSeconds(30));
        when(step.variables(any(MessageVariables.class)).send().join().getMessageKey()).thenReturn(55L);
        clearInvocations(step);
        assertEquals("55", service.publishMessage(new CorrelateMessageCommand(
                "p1", Duration.ofSeconds(30), message)).messageKey());
        verify(step).variables(new MessageVariables(message));
    }

    @Test
    void messageStartIncludesItsOwnContext() {
        PublishMessageCommandStep3 step = client.newPublishMessageCommand().messageName("approval")
                .correlationKey("p1").messageId("evt1").timeToLive(Duration.ZERO);
        service.publishStartMessage(new CorrelateMessageCommand("p1", Duration.ZERO, message));
        verify(step).variables(new MessageStartVariables(message,
                new WorkflowContext(new TraceContext(null, null))));
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = {"LATEST", "3"})
    void startsRequestedVersion(String version) {
        CreateProcessInstanceCommandStep2 command = client.newCreateInstanceCommand().bpmnProcessId("data-processing");
        CreateProcessInstanceCommandStep3 selected = "3".equals(version) ? command.version(3) : command.latestVersion();
        ProcessInstanceEvent result = mock(ProcessInstanceEvent.class);
        when(result.getProcessInstanceKey()).thenReturn(123L);
        when(result.getVersion()).thenReturn(3);
        when(selected.variables(any(MessageStartVariables.class)).send().join()).thenReturn(result);
        clearInvocations(selected);
        var origin = new WorkflowContext.Origin("HTTP", 15, "payments");
        InstanceStartResponseDto response = service.startInstance(new StartInstanceCommand(
                "data-processing", version, message, origin));
        verify(history).record(origin, 123L);
        ArgumentCaptor<MessageStartVariables> captured = ArgumentCaptor.captor();
        verify(selected).variables(captured.capture());
        assertEquals(message, captured.getValue().connectionProfileInboundMessage().get(message.messageName()));
        assertNotNull(captured.getValue().workflowContext());
        assertEquals("123", response.instanceId());
        assertEquals(3, response.workflowVersion());
    }

    @Test
    void rejectsInvalidVersion() {
        assertThrows(InvalidWorkflowVersionException.class, () -> service.startInstance(request("0")));
    }
}
