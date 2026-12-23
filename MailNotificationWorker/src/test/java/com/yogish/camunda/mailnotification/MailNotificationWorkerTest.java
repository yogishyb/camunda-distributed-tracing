package com.yogish.camunda.mailnotification;

import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.yogish.camunda.common.tracing.WorkflowTracing;
import com.yogish.camunda.common.worker.JobVariables;
import com.yogish.camunda.common.worker.DeferredJobException;
import com.yogish.camunda.mailnotification.service.UncertainMailDeliveryException;
import io.camunda.client.api.worker.JobWorker;
import com.yogish.camunda.common.worker.WorkerContext;
import com.yogish.camunda.mailnotification.service.EmailService;
import io.camunda.client.CamundaClient;
import io.camunda.client.api.response.ActivatedJob;
import io.camunda.client.api.worker.JobClient;
import io.opentelemetry.api.OpenTelemetry;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.mail.MailAuthenticationException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.*;

class MailNotificationWorkerTest {
    private final EmailService emailService = mock(EmailService.class);
    private final MailNotificationWorker worker = new MailNotificationWorker(
            mock(CamundaClient.class), "example", new WorkflowTracing(OpenTelemetry.noop()), emailService);

    @Test
    void returnsOnlyTheTypedResult() {
        assertEquals(new NotificationOutput("SIMULATED"), worker.doWork(
                new NotificationInput("to@example.org", "test", "hello"), new WorkerContext(null, 1L, Map.of())));
        verify(emailService).sendEmail("to@example.org", "test", "hello");
    }

    @Test
    void defersAuthenticationFailuresInCamunda() {
        JobClient commands = mock(JobClient.class, RETURNS_DEEP_STUBS);
        ActivatedJob job = mock(ActivatedJob.class);
        when(job.getElementId()).thenReturn("Notify");
        when(job.getRetries()).thenReturn(3);
        when(job.getVariablesAsType(JobVariables.class)).thenReturn(new JobVariables(null,
                JsonNodeFactory.instance.objectNode().put("to", "to@example.org")
                        .put("subject", "test").put("body", "hello")));
        when(emailService.authenticationBackoff()).thenReturn(Duration.ofMinutes(15));
        doThrow(new MailAuthenticationException("454")).when(emailService).sendEmail(any(), any(), any());

        worker.handle(commands, job);

        verify(commands.newFailCommand(0L).retries(2).retryBackoff(Duration.ofMinutes(15))
                .errorMessage(startsWith("example failed: MailAuthenticationException [flow-v1 backoff=900000ms "))).send();
        verify(commands, never()).newCompleteCommand(anyLong());
    }
    @Test
    void openCircuitPreservesActivatedJobRetries() {
        JobClient commands = mock(JobClient.class, RETURNS_DEEP_STUBS);
        ActivatedJob job = validJob();
        doThrow(new DeferredJobException(Duration.ofSeconds(30)))
                .when(emailService).sendEmail(any(), any(), any());
        worker.handle(commands, job);
        verify(commands.newFailCommand(0L).retries(3).retryBackoff(Duration.ofSeconds(30))
                .errorMessage(startsWith("example failed: DeferredJobException [flow-v1 backoff=30000ms "))).send();
        verify(commands, never()).newCompleteCommand(anyLong());
    }

    @Test
    void uncertainSubmissionRequiresManualReview() {
        JobClient commands = mock(JobClient.class, RETURNS_DEEP_STUBS);
        ActivatedJob job = validJob();
        doThrow(new UncertainMailDeliveryException()).when(emailService).sendEmail(any(), any(), any());
        worker.handle(commands, job);
        verify(commands.newFailCommand(0L).retries(0)
                .errorMessage("SMTP delivery outcome uncertain; verify before retrying")).send();
        verify(commands, never()).newCompleteCommand(anyLong());
    }

    @Test
    void pausesAndResumesExactlyOneRegistrationAndNeverRestartsAfterShutdown() {
        CamundaClient client = mock(CamundaClient.class, RETURNS_DEEP_STUBS);
        var handler = new MailNotificationWorker(client, "example", new WorkflowTracing(OpenTelemetry.noop()), emailService);
        var builder = client.newWorker().jobType("example").handler(handler);
        JobWorker first = mock(JobWorker.class);
        JobWorker second = mock(JobWorker.class);
        when(builder.open()).thenReturn(first, second);
        handler.registerWorker();
        when(emailService.circuitOpen()).thenReturn(true);
        handler.reconcileAdmission();
        handler.reconcileAdmission();
        verify(first).close();
        verify(builder, times(1)).open();
        doAnswer(invocation -> {
            when(emailService.circuitOpen()).thenReturn(false);
            return null;
        }).when(emailService).probeIfDue();
        handler.reconcileAdmission();
        handler.reconcileAdmission();
        verify(builder, times(2)).open();
        handler.closeWorker();
        handler.reconcileAdmission();
        verify(second).close();
        verify(builder, times(2)).open();
    }

    private ActivatedJob validJob() {
        ActivatedJob job = mock(ActivatedJob.class);
        when(job.getElementId()).thenReturn("Notify");
        when(job.getRetries()).thenReturn(3);
        when(job.getVariablesAsType(JobVariables.class)).thenReturn(new JobVariables(null,
                JsonNodeFactory.instance.objectNode().put("to", "to@example.org")
                        .put("subject", "test").put("body", "hello")));
        return job;
    }
}
