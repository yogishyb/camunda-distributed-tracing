package com.yogish.camunda.datavalidator.worker;

import com.yogish.camunda.datavalidator.model.ValidatorConfig;
import com.yogish.camunda.datavalidator.model.ValidationOutput;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.TextNode;
import com.yogish.camunda.common.worker.JobVariables;
import com.yogish.camunda.common.worker.WorkerResult;
import io.camunda.client.api.response.ActivatedJob;
import io.camunda.client.api.worker.JobClient;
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
    private final WorkerContext context = new WorkerContext("tenant-a", 1L, Map.of("dmnTableName", "claims"));

    @Test
    void bindsTaskConfigAndReturnsOnlyTheNamedResult() throws Exception {
        ObjectMapper mapper = new ObjectMapper();
        JobVariables variables = mapper.readValue("""
                {"workerConfig":{"payloadToValidate":"{}","dmnLookupParameters":{"orgId":"A"}}}
                """, JobVariables.class);
        ActivatedJob job = mock(ActivatedJob.class);
        JobClient commands = mock(JobClient.class, RETURNS_DEEP_STUBS);
        when(job.getVariablesAsType(JobVariables.class)).thenReturn(variables);
        when(job.getCustomHeaders()).thenReturn(Map.of("dmnTableName", "claims", "workerOutputKeyName", "validation"));
        when(job.getTenantId()).thenReturn("tenant-a");
        when(registry.lookup("claims", Map.of("orgId", TextNode.valueOf("A")), "tenant-a"))
                .thenReturn(new RegisteredSchema("JSON", "{}"));

        worker.handle(commands, job);

        verify(commands.newCompleteCommand(0L).variables(new WorkerResult<>(Map.of(
                "validation", new ValidationOutput(true, "JSON"))))).send();
        verify(commands, never()).newFailCommand(anyLong());
    }

    @Test
    void validatesWithArbitraryDecisionInputsAndJobTenant() {
        ValidatorConfig input = new ValidatorConfig("{}", Map.of("orgId", TextNode.valueOf("A")));
        when(registry.lookup("claims", input.dmnLookupParameters(), "tenant-a"))
                .thenReturn(new RegisteredSchema("JSON", "{}"));
        assertEquals(new ValidationOutput(true, "JSON"), worker.doWork(input, context));
        verify(registry).lookup("claims", input.dmnLookupParameters(), "tenant-a");
    }

    @Test
    void rejectsMissingMappingOrHeaderWithoutLookup() {
        assertThrows(NonRetryableJobException.class, () -> worker.doWork(new ValidatorConfig("{}", Map.of()), context));
        assertThrows(NonRetryableJobException.class, () -> worker.doWork(
                new ValidatorConfig("{}", Map.of("key", TextNode.valueOf("x"))),
                new WorkerContext(null, 1L, Map.of())));
        verifyNoInteractions(registry);
    }
}
