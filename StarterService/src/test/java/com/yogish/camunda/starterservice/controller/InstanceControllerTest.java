package com.yogish.camunda.starterservice.controller;

import com.yogish.camunda.starterservice.dto.StartInstanceDto;
import io.camunda.client.CamundaClient;
import io.camunda.client.api.response.ProcessInstanceEvent;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.mock.web.MockMultipartFile;
import org.springframework.web.server.ResponseStatusException;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class InstanceControllerTest {
    private final CamundaClient client = mock(CamundaClient.class, RETURNS_DEEP_STUBS);
    private final InstanceController controller = new InstanceController(client);

    private StartInstanceDto request(String version) {
        var request = new StartInstanceDto();
        request.setWorkflowName("data-processing");
        request.setWorkflowVersion(version);
        request.setPayloadFile(new MockMultipartFile("payloadFile", "café".getBytes(StandardCharsets.UTF_8)));
        return request;
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = {"LATEST", "3"})
    void startsRequestedVersion(String version) throws IOException {
        var command = client.newCreateInstanceCommand().bpmnProcessId("data-processing");
        var selected = "3".equals(version) ? command.version(3) : command.latestVersion();
        var result = mock(ProcessInstanceEvent.class);
        when(result.getProcessInstanceKey()).thenReturn(123L);
        when(result.getVersion()).thenReturn(3);
        when(selected.variables(Map.of("payload", "café")).send().join()).thenReturn(result);
        var response = controller.startInstance(request(version));
        assertEquals("123", response.instanceId());
        assertEquals(3, response.workflowVersion());
    }

    @Test
    void rejectsInvalidVersion() {
        var error = assertThrows(ResponseStatusException.class,
                () -> controller.startInstance(request("0")));
        assertEquals(400, error.getStatusCode().value());
    }
}
