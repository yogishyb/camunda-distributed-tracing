package com.yogish.camunda.datavalidator.worker;

import com.yogish.camunda.datavalidator.ValidationInput;
import com.yogish.camunda.datavalidator.ValidationOutput;

import com.fasterxml.jackson.databind.node.TextNode;
import com.yogish.camunda.common.exception.NonRetryableJobException;
import com.yogish.camunda.common.tracing.WorkflowTracing;
import com.yogish.camunda.common.worker.WorkerContext;
import com.yogish.camunda.datavalidator.schema.*;
import io.camunda.client.CamundaClient;
import io.opentelemetry.api.OpenTelemetry;
import java.util.Map;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class DataValidatorWorkerTest {
    private final DmnSchemaRegistry registry = mock(DmnSchemaRegistry.class);
    private final DataValidatorWorker worker = new DataValidatorWorker(mock(CamundaClient.class),
            "data-validator", registry, new SchemaValidatorFactory(new JsonSchemaValidator()), new WorkflowTracing(OpenTelemetry.noop()));
    private final WorkerContext context = new WorkerContext("tenant-a", 1L, Map.of("decisionId", "claims"));

    @Test
    void validatesWithArbitraryDecisionInputsAndJobTenant() {
        ValidationInput input = new ValidationInput("{}", Map.of("orgId", TextNode.valueOf("A")));
        when(registry.lookup("claims", input.lookupParameters(), "tenant-a"))
                .thenReturn(new RegisteredSchema("JSON", "{}"));
        assertEquals(new ValidationOutput(true, "JSON"), worker.doWork(input, context));
        verify(registry).lookup("claims", input.lookupParameters(), "tenant-a");
    }

    @Test
    void rejectsMissingMappingOrHeaderWithoutLookup() {
        assertThrows(NonRetryableJobException.class, () -> worker.doWork(new ValidationInput("{}", Map.of()), context));
        assertThrows(NonRetryableJobException.class, () -> worker.doWork(
                new ValidationInput("{}", Map.of("key", TextNode.valueOf("x"))),
                new WorkerContext(null, 1L, Map.of())));
        verifyNoInteractions(registry);
    }
}
