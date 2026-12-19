package com.yogish.camunda.starterservice.service.impl;

import com.yogish.camunda.starterservice.dto.response.InstanceStartResponseDto;
import com.yogish.camunda.starterservice.service.InvalidWorkflowVersionException;
import com.yogish.camunda.starterservice.service.StartInstanceCommand;
import com.yogish.camunda.common.tracing.WorkflowTracing;
import io.opentelemetry.api.OpenTelemetry;
import io.camunda.client.CamundaClient;
import io.camunda.client.api.command.CreateProcessInstanceCommandStep1.CreateProcessInstanceCommandStep2;
import io.camunda.client.api.command.CreateProcessInstanceCommandStep1.CreateProcessInstanceCommandStep3;
import io.camunda.client.api.response.ProcessInstanceEvent;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class CamundaInstanceServiceTest {
    private final CamundaClient client = mock(CamundaClient.class, RETURNS_DEEP_STUBS);
    private final CamundaInstanceService service = new CamundaInstanceService(client, new WorkflowTracing(OpenTelemetry.noop()));

    private StartInstanceCommand request(String version) {
        return new StartInstanceCommand("data-processing", version, "CLIENT-A", "PAYMENT-V1", "{\"name\":\"café\"}");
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
        when(selected.variables(Map.of("payload", "{\"name\":\"café\"}", "clientCode", "CLIENT-A",
                                  "schemaId", "PAYMENT-V1", WorkflowTracing.WORKFLOW_CONTEXT,
                                  Map.of(WorkflowTracing.TRACE_CONTEXT, Map.of()))).send().join()).thenReturn(result);
        InstanceStartResponseDto response = service.startInstance(request(version));
        assertEquals("123", response.instanceId());
        assertEquals(3, response.workflowVersion());
    }

    @Test
    void rejectsInvalidVersion() {
        assertThrows(InvalidWorkflowVersionException.class, () -> service.startInstance(request("0")));
    }
}
