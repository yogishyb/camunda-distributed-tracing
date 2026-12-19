package com.yogish.camunda.datavalidator;

import com.yogish.camunda.common.exception.NonRetryableJobException;
import com.yogish.camunda.datavalidator.schema.*;
import com.yogish.camunda.common.tracing.WorkflowTracing;
import io.opentelemetry.api.OpenTelemetry;
import io.camunda.client.CamundaClient;
import io.camunda.client.api.response.ActivatedJob;
import java.util.Map;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class DataValidatorWorkerTest {
    private final DmnSchemaRegistry registry = mock(DmnSchemaRegistry.class);
    private final DataValidatorWorker worker = new DataValidatorWorker(mock(CamundaClient.class),
            "data-validator", registry, new SchemaValidatorFactory(new JsonSchemaValidator()), new WorkflowTracing(OpenTelemetry.noop()));
    private final ActivatedJob job = mock(ActivatedJob.class);

    @Test
    void validatesWithTenantScopedRegistration() {
        when(job.getTenantId()).thenReturn("tenant-a");
        when(job.getVariablesAsMap()).thenReturn(Map.of("clientCode", "CLIENT-A", "schemaId", "V1", "payload", "{}"));
        when(registry.lookup("CLIENT-A", "V1", "tenant-a")).thenReturn(new RegisteredSchema("JSON", "{\"type\":\"object\"}"));
        assertEquals(Map.of("validated", true), worker.doWork(job));
        verify(registry).lookup("CLIENT-A", "V1", "tenant-a");
    }

    @Test
    void rejectsMissingSchemaIdWithoutLookup() {
        when(job.getVariablesAsMap()).thenReturn(Map.of("clientCode", "CLIENT-A", "payload", "{}"));
        assertThrows(NonRetryableJobException.class, () -> worker.doWork(job));
        verifyNoInteractions(registry);
    }
}
