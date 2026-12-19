package com.yogish.camunda.datatransformer.worker;

import com.yogish.camunda.common.tracing.WorkflowTracing;
import com.yogish.camunda.common.worker.WorkerContext;
import io.camunda.client.CamundaClient;
import io.opentelemetry.api.OpenTelemetry;
import java.util.Map;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;

class DataTransformerWorkerTest {
    @Test
    void returnsOnlyTheTypedResult() {
        DataTransformerWorker worker = new DataTransformerWorker(mock(CamundaClient.class),
                "example", new WorkflowTracing(OpenTelemetry.noop()));
        assertEquals(new TransformationOutput("HELLO"), worker.doWork(
                new TransformationInput(" hello "), new WorkerContext(null, 1L, Map.of())));
    }
}
