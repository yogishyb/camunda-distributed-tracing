package com.yogish.camunda.common.worker;

import com.yogish.camunda.common.tracing.WorkflowTracing;
import io.camunda.client.CamundaClient;
import io.camunda.client.api.response.ActivatedJob;
import io.camunda.client.api.worker.JobClient;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import java.util.Map;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class TracedJobHandlerTest {
    @Test
    void recordsJobFailuresAndRetryAttemptsWithTheOriginalTrace() {
        InMemorySpanExporter exporter = InMemorySpanExporter.create();
        try (SdkTracerProvider provider = SdkTracerProvider.builder()
                     .addSpanProcessor(SimpleSpanProcessor.create(exporter)).build()) {
            WorkflowTracing tracing = new WorkflowTracing(OpenTelemetrySdk.builder()
                    .setTracerProvider(provider).build());
            Span start = tracing.startSpan("start", SpanKind.CLIENT, Context.root());
            Map<String, Object> variables;
            try (Scope scope = start.makeCurrent()) {
                variables = Map.of(WorkflowTracing.WORKFLOW_CONTEXT, tracing.createWorkflowContext());
            } finally {
                start.end();
            }
            ActivatedJob job = mock(ActivatedJob.class);
            when(job.getVariablesAsMap()).thenReturn(variables);
            when(job.getRetries()).thenReturn(3);
            CamundaClient client = mock(CamundaClient.class);
            JobClient commands = mock(JobClient.class, RETURNS_DEEP_STUBS);
            AbstractJobHandler handler = new AbstractJobHandler(client, "validator", tracing) {
                @Override
                protected Map<String, Object> doWork(ActivatedJob job) {
                    throw new IllegalStateException("temporary failure");
                }
            };

            handler.handle(commands, job);
            when(job.getRetries()).thenReturn(2);
            handler.handle(commands, job);
            SpanData first = exporter.getFinishedSpanItems().get(1);
            SpanData second = exporter.getFinishedSpanItems().get(2);
            assertEquals(start.getSpanContext().getTraceId(), first.getTraceId());
            assertEquals(first.getTraceId(), second.getTraceId());
            assertEquals(first.getParentSpanId(), second.getParentSpanId());
            assertNotEquals(first.getSpanId(), second.getSpanId());
            assertEquals(StatusCode.ERROR, first.getStatus().getStatusCode());
            assertEquals(2L, first.getAttributes().get(AttributeKey.longKey("camunda.job.retries.remaining")));
            assertEquals(1L, second.getAttributes().get(AttributeKey.longKey("camunda.job.retries.remaining")));
            assertEquals(StatusCode.ERROR, second.getStatus().getStatusCode());
            verify(commands, never()).newCompleteCommand(anyLong());
            assertFalse(Span.current().getSpanContext().isValid());
        }
    }

    @Test
    void rejectsOutputsThatWouldOverwriteReservedContext() {
        InMemorySpanExporter exporter = InMemorySpanExporter.create();
        try (SdkTracerProvider provider = SdkTracerProvider.builder()
                     .addSpanProcessor(SimpleSpanProcessor.create(exporter)).build()) {
            WorkflowTracing tracing = new WorkflowTracing(OpenTelemetrySdk.builder()
                    .setTracerProvider(provider).build());
            ActivatedJob job = mock(ActivatedJob.class);
            JobClient commands = mock(JobClient.class, RETURNS_DEEP_STUBS);
            AbstractJobHandler handler = new AbstractJobHandler(mock(CamundaClient.class), "worker", tracing) {
                @Override
                protected Map<String, Object> doWork(ActivatedJob job) {
                    return Map.of(WorkflowTracing.WORKFLOW_CONTEXT, Map.of());
                }
            };
            handler.handle(commands, job);
            verify(commands.newFailCommand(0L).retries(0)
                    .errorMessage("Job output cannot replace workflowContext")).send();
            verify(commands, never()).newCompleteCommand(anyLong());
            assertEquals(StatusCode.ERROR, exporter.getFinishedSpanItems().getFirst().getStatus().getStatusCode());
        }
    }
}
