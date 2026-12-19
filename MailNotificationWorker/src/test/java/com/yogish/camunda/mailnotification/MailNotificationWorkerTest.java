package com.yogish.camunda.mailnotification;

import com.yogish.camunda.common.tracing.WorkflowTracing;
import com.yogish.camunda.common.worker.WorkerContext;
import io.camunda.client.CamundaClient;
import io.opentelemetry.api.OpenTelemetry;
import java.util.Map;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;

class MailNotificationWorkerTest {
    @Test
    void returnsOnlyTheTypedResult() {
        MailNotificationWorker worker = new MailNotificationWorker(mock(CamundaClient.class),
                "example", new WorkflowTracing(OpenTelemetry.noop()));
        assertEquals(new NotificationOutput("SIMULATED"), worker.doWork(
                new NotificationInput(" hello "), new WorkerContext(null, 1L, Map.of())));
    }
}
