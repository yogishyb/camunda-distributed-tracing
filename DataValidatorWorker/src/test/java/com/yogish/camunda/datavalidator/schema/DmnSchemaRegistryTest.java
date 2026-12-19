package com.yogish.camunda.datavalidator.schema;

import com.yogish.camunda.common.exception.NonRetryableJobException;
import io.camunda.client.CamundaClient;
import io.camunda.client.api.command.EvaluateDecisionCommandStep1.EvaluateDecisionCommandStep2;
import io.camunda.client.api.response.EvaluateDecisionResponse;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class DmnSchemaRegistryTest {
    private final CamundaClient client = mock(CamundaClient.class, RETURNS_DEEP_STUBS);
    private final DmnSchemaRegistry registry = new DmnSchemaRegistry(client, "registry");
    private final Map<String, Object> inputs = Map.of("clientCode", "CLIENT-A", "schemaId", "PAYMENT-V1");
    private final EvaluateDecisionResponse response = mock(EvaluateDecisionResponse.class);

    private void mockResponse(String output) {
        EvaluateDecisionCommandStep2 command = client.newEvaluateDecisionCommand().decisionId("registry").variables(inputs);
        when(command.send().join()).thenReturn(response);
        clearInvocations(command);
        when(response.getDecisionOutput()).thenReturn(output);
    }

    @Test
    void retrievesOnlyTheMatchingRegistration() {
        mockResponse("{\"schemaType\":\"JSON\",\"schema\":\"{}\"}");
        assertEquals(new RegisteredSchema("JSON", "{}"), registry.lookup("CLIENT-A", "PAYMENT-V1", null));
        verify(client.newEvaluateDecisionCommand().decisionId("registry").variables(inputs)).send();
    }

    @ParameterizedTest
    @ValueSource(strings = {"null", "[]", "[{},{}]", "{}", "{\"schemaType\":\"JSON\"}", "not JSON"})
    void rejectsMissingOrInvalidDecisionOutputs(String output) {
        mockResponse(output);
        assertThrows(NonRetryableJobException.class, () -> registry.lookup("CLIENT-A", "PAYMENT-V1", null));
    }

    @Test
    void usesTheJobTenant() {
        EvaluateDecisionCommandStep2 command = client.newEvaluateDecisionCommand().decisionId("registry").variables(inputs);
        EvaluateDecisionCommandStep2 tenantCommand = command.tenantId("tenant-a");
        when(tenantCommand.send().join()).thenReturn(response);
        when(response.getDecisionOutput()).thenReturn("{\"schemaType\":\"JSON\",\"schema\":\"{}\"}");
        clearInvocations(command, tenantCommand);
        assertEquals(new RegisteredSchema("JSON", "{}"), registry.lookup("CLIENT-A", "PAYMENT-V1", "tenant-a"));
        verify(command).tenantId("tenant-a");
        verify(tenantCommand).send();
    }

    @Test
    void decisionEvaluationFailureIsPermanent() {
        mockResponse("null");
        when(response.getFailedDecisionId()).thenReturn("registry");
        assertThrows(NonRetryableJobException.class, () -> registry.lookup("CLIENT-A", "PAYMENT-V1", null));
    }

    @Test
    void propagatesTransientTransportFailure() {
        EvaluateDecisionCommandStep2 command = client.newEvaluateDecisionCommand().decisionId("registry").variables(inputs);
        when(command.send()).thenThrow(new IllegalStateException("Unavailable"));
        assertThrows(IllegalStateException.class, () -> registry.lookup("CLIENT-A", "PAYMENT-V1", null));
    }
}
