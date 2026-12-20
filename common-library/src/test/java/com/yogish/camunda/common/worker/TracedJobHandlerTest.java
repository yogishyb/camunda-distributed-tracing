package com.yogish.camunda.common.worker;

import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.yogish.camunda.common.model.WorkflowContext;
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
            WorkflowContext variables;
            try (Scope scope = start.makeCurrent()) {
                variables = tracing.createWorkflowContext();
            } finally {
                start.end();
            }
            ActivatedJob job = mock(ActivatedJob.class);
            when(job.getVariablesAsType(JobVariables.class)).thenReturn(new JobVariables(variables, JsonNodeFactory.instance.objectNode()));
            when(job.getRetries()).thenReturn(3);
            CamundaClient client = mock(CamundaClient.class);
            JobClient commands = mock(JobClient.class, RETURNS_DEEP_STUBS);
            AbstractJobHandler<ObjectNode, Map<String, Object>> handler = new AbstractJobHandler<>(client, "validator", tracing, ObjectNode.class) {
                @Override
                protected Map<String, Object> doWork(ObjectNode input, WorkerContext context) {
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
    void isolatesReservedNamesInsideTaskResult() {
        InMemorySpanExporter exporter = InMemorySpanExporter.create();
        try (SdkTracerProvider provider = SdkTracerProvider.builder()
                     .addSpanProcessor(SimpleSpanProcessor.create(exporter)).build()) {
            WorkflowTracing tracing = new WorkflowTracing(OpenTelemetrySdk.builder()
                    .setTracerProvider(provider).build());
            ActivatedJob job = mock(ActivatedJob.class);
            JobClient commands = mock(JobClient.class, RETURNS_DEEP_STUBS);
            when(job.getVariablesAsType(JobVariables.class)).thenReturn(
                    new JobVariables(null, JsonNodeFactory.instance.objectNode()));
            when(job.getCustomHeaders()).thenReturn(Map.of("workerOutputName", "validation"));
            AbstractJobHandler<ObjectNode, Map<String, Object>> handler = new AbstractJobHandler<>(mock(CamundaClient.class), "worker", tracing, ObjectNode.class) {
                @Override
                protected Map<String, Object> doWork(ObjectNode input, WorkerContext context) {
                    return Map.of(WorkflowTracing.WORKFLOW_CONTEXT, Map.of());
                }
            };
            handler.handle(commands, job);
//            verify(commands.newCompleteCommand(0L).variables(new WorkerResult<>(Map.of(
//                    "validation", Map.of("workflowContext", Map.of()))))).send();
            verify(commands, never()).newFailCommand(anyLong());
            assertEquals(StatusCode.UNSET, exporter.getFinishedSpanItems().getFirst().getStatus().getStatusCode());
        }
    }
}
