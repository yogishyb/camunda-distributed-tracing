package com.yogish.camunda.common.worker;

import com.yogish.camunda.common.exception.NonRetryableJobException;
import com.yogish.camunda.common.tracing.WorkflowTracing;
import io.opentelemetry.api.OpenTelemetry;

import io.camunda.client.CamundaClient;
import io.camunda.client.api.response.ActivatedJob;
import io.camunda.client.api.worker.JobClient;
import io.camunda.client.api.worker.JobWorker;
import io.camunda.client.api.worker.JobWorkerBuilderStep1.JobWorkerBuilderStep3;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.Test;

import static org.mockito.Mockito.*;

class AbstractJobHandlerTest {
    private final CamundaClient client = mock(CamundaClient.class, RETURNS_DEEP_STUBS);
    private final JobClient commands = mock(JobClient.class, RETURNS_DEEP_STUBS);
    private final ActivatedJob job = mock(ActivatedJob.class);
    private final AbstractJobHandler handler = new AbstractJobHandler(client, "validate", new WorkflowTracing(OpenTelemetry.noop())) {
        @Override
        protected Map<String, Object> doWork(ActivatedJob job) {
            if (job.getVariablesAsMap().isEmpty()) {
                throw new IllegalArgumentException();
            }
            return Map.of("validated", true);
        }
    };

    @Test
    void registersAndClosesOnlyOnce() {
        JobWorkerBuilderStep3 builder = client.newWorker().jobType("validate").handler(handler);
        JobWorker worker = mock(JobWorker.class);
        when(builder.open()).thenReturn(worker);
        handler.registerWorker();
        handler.registerWorker();
        verify(builder).open();
        handler.closeWorker();
        handler.closeWorker();
        verify(worker).close();
    }

    @Test
    void completesWithOutput() {
        when(job.getVariablesAsMap()).thenReturn(Map.of("payload", "hello"));
        handler.handle(commands, job);
        verify(commands.newCompleteCommand(0L).variables(Map.of("validated", true))).send();
        verify(commands, never()).newFailCommand(anyLong());
    }

    @Test
    void permanentFailureCreatesIncidentWithoutRetries() {
        AbstractJobHandler permanent = new AbstractJobHandler(client, "validate", new WorkflowTracing(OpenTelemetry.noop())) {
            @Override
            protected Map<String, Object> doWork(ActivatedJob job) {
                throw new NonRetryableJobException("JSON schema validation failed");
            }
        };
        when(job.getRetries()).thenReturn(3);
        permanent.handle(commands, job);
        verify(commands.newFailCommand(0L).retries(0)
                .errorMessage("JSON schema validation failed")).send();
        verify(commands, never()).newCompleteCommand(anyLong());
    }

    @Test
    void failsWithOneFewerRetry() {
        when(job.getRetries()).thenReturn(3);
        handler.handle(commands, job);
        verify(commands.newFailCommand(0L).retries(2).retryBackoff(Duration.ofSeconds(5))
                .errorMessage("validate failed: IllegalArgumentException")).send();
        verify(commands, never()).newCompleteCommand(anyLong());
    }
}
