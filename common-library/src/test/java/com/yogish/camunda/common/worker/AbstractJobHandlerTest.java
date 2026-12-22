package com.yogish.camunda.common.worker;

import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.yogish.camunda.common.exception.NonRetryableJobException;
import com.yogish.camunda.common.tracing.WorkflowTracing;
import io.camunda.client.CamundaClient;
import io.camunda.client.api.response.ActivatedJob;
import io.camunda.client.api.worker.JobClient;
import io.camunda.client.api.worker.JobWorker;
import io.camunda.client.api.worker.JobWorkerBuilderStep1.JobWorkerBuilderStep3;
import io.opentelemetry.api.OpenTelemetry;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.Test;
import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.slf4j.LoggerFactory;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static org.mockito.Mockito.*;

class AbstractJobHandlerTest {
    private final CamundaClient client = mock(CamundaClient.class, RETURNS_DEEP_STUBS);
    private final JobClient commands = mock(JobClient.class, RETURNS_DEEP_STUBS);
    private final ActivatedJob job = mock(ActivatedJob.class);
    private final AbstractJobHandler<ObjectNode, Map<String, Object>> handler = new AbstractJobHandler<>(client, "validate", new WorkflowTracing(OpenTelemetry.noop()), ObjectNode.class) {
        @Override
        protected Map<String, Object> doWork(ObjectNode input, WorkerContext context) {
            if (input.isEmpty()) {
                throw new IllegalArgumentException();
            }
            return Map.of("validated", true);
        }
    };

    @org.junit.jupiter.api.BeforeEach
    void setUp() {
        when(job.getVariablesAsType(JobVariables.class)).thenReturn(new JobVariables(null,
                JsonNodeFactory.instance.objectNode()));
        when(job.getElementId()).thenReturn("Activity-1");
    }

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
        when(job.getVariablesAsType(JobVariables.class)).thenReturn(new JobVariables(null,
                JsonNodeFactory.instance.objectNode().put("payload", "hello")));
        handler.handle(commands, job);
        verify(commands.newCompleteCommand(0L).variables(new WorkerResult<>(Map.of("validate_Activity_1", Map.of("validated", true))))).send();
        verify(commands, never()).newFailCommand(anyLong());
    }

    @Test
    void permanentFailureCreatesIncidentWithoutRetries() {
        AbstractJobHandler<ObjectNode, Map<String, Object>> permanent = new AbstractJobHandler<>(client, "validate", new WorkflowTracing(OpenTelemetry.noop()), ObjectNode.class) {
            @Override
            protected Map<String, Object> doWork(ObjectNode input, WorkerContext context) {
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
    void applicationLogsDoNotContainBusinessPayloadOrExceptionMessage() {
        String secret = "must-not-appear-in-worker-logs";
        Logger logger = (Logger) LoggerFactory.getLogger(AbstractJobHandler.class);
        Level previous = logger.getLevel();
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        logger.setLevel(Level.INFO);
        try {
            when(job.getVariablesAsType(JobVariables.class)).thenReturn(new JobVariables(null,
                    JsonNodeFactory.instance.objectNode().put("payload", secret)));
            var successful = new AbstractJobHandler<ObjectNode, Map<String, Object>>(client, "validate",
                    new WorkflowTracing(OpenTelemetry.noop()), ObjectNode.class) {
                @Override protected Map<String, Object> doWork(ObjectNode input, WorkerContext context) {
                    return Map.of("value", secret);
                }
            };
            successful.handle(commands, job);
            var failure = new AbstractJobHandler<ObjectNode, Map<String, Object>>(client, "validate",
                    new WorkflowTracing(OpenTelemetry.noop()), ObjectNode.class) {
                @Override protected Map<String, Object> doWork(ObjectNode input, WorkerContext context) {
                    throw new IllegalArgumentException(secret);
                }
            };
            failure.handle(commands, job);
            assertTrue(appender.list.stream().anyMatch(event -> event.getFormattedMessage().contains("Completed job")));
            assertTrue(appender.list.stream().anyMatch(event -> event.getFormattedMessage().contains("failed (IllegalArgumentException)")));
            assertFalse(appender.list.stream().anyMatch(event -> event.getFormattedMessage().contains(secret) || event.getThrowableProxy()!=null));
        } finally {
            logger.detachAppender(appender);
            logger.setLevel(previous);
            appender.stop();
        }
    }

    @Test
    void failsWithOneFewerRetry() {
        when(job.getRetries()).thenReturn(3);
        handler.handle(commands, job);
        verify(commands.newFailCommand(0L).retries(2).retryBackoff(Duration.ofSeconds(5))
                .errorMessage(startsWith("validate failed: IllegalArgumentException [flow-v1 backoff=5000ms "))).send();
        verify(commands, never()).newCompleteCommand(anyLong());
    }

    @Test
    void rejectsMissingInputWithoutBusinessExecution() {
        when(job.getVariablesAsType(JobVariables.class)).thenReturn(new JobVariables(null, null));
        handler.handle(commands, job);
        verify(commands.newFailCommand(0L).retries(0).errorMessage("Missing workerConfig mapping")).send();
        verify(commands, never()).newCompleteCommand(anyLong());
    }

    @Test
    void resolvesAliasOrNormalizesFallback() {
        org.junit.jupiter.api.Assertions.assertEquals("approval",
                WorkerOutputResolver.resolve(" approval ", "mail-worker", "A"));
        org.junit.jupiter.api.Assertions.assertEquals("mail_worker_A_1",
                WorkerOutputResolver.resolve(" ", "mail-worker", "A-1"));
        org.junit.jupiter.api.Assertions.assertThrows(NonRetryableJobException.class,
                () -> WorkerOutputResolver.resolve("bad.path", "worker", "x"));
    }
}
