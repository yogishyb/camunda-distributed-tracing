package com.yogish.camunda.common.tracing;

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class WorkflowTracingTest {

    @Test
    void propagatesAcrossIndependentSdksAndPreservesContextAfterEventMerge() {
        InMemorySpanExporter starterSpans = InMemorySpanExporter.create();
        InMemorySpanExporter workerSpans = InMemorySpanExporter.create();
        try (SdkTracerProvider starterProvider = SdkTracerProvider.builder()
                     .addSpanProcessor(SimpleSpanProcessor.create(starterSpans)).build();
             SdkTracerProvider workerProvider = SdkTracerProvider.builder()
                     .addSpanProcessor(SimpleSpanProcessor.create(workerSpans)).build()) {
            WorkflowTracing starter = new WorkflowTracing(OpenTelemetrySdk.builder()
                    .setTracerProvider(starterProvider).build());
            WorkflowTracing worker = new WorkflowTracing(OpenTelemetrySdk.builder()
                    .setTracerProvider(workerProvider).build());

            Span producer = starter.startSpan("start", SpanKind.CLIENT, Context.root());
            Map<String, Object> variables = new HashMap<>();
            try (Scope scope = producer.makeCurrent()) {
                variables.put(WorkflowTracing.WORKFLOW_CONTEXT, starter.createWorkflowContext());
            } finally {
                producer.end();
            }
            // Same top-level merge contract as an intermediate message containing only eventMessage.
            Object original = variables.get(WorkflowTracing.WORKFLOW_CONTEXT);
            variables.putAll(Map.of("eventMessage", Map.of("payload", "second event")));
            assertEquals(original, variables.get(WorkflowTracing.WORKFLOW_CONTEXT));

            Context parent = worker.extractWorkflowContext(variables);
            Span consumer = worker.startSpan("worker", SpanKind.CONSUMER, parent);
            try (Scope scope = consumer.makeCurrent()) {
                worker.inSpan("validate", SpanKind.INTERNAL, () -> {
                    assertEquals(consumer.getSpanContext().getTraceId(),
                            Span.current().getSpanContext().getTraceId());
                });
            } finally {
                consumer.end();
            }
            SpanData exportedStart = starterSpans.getFinishedSpanItems().getFirst();
            SpanData exportedWorker = workerSpans.getFinishedSpanItems().stream()
                    .filter(span -> span.getName().equals("worker")).findFirst().orElseThrow();
            SpanData child = workerSpans.getFinishedSpanItems().stream()
                    .filter(span -> span.getName().equals("validate")).findFirst().orElseThrow();
            assertEquals(exportedStart.getTraceId(), exportedWorker.getTraceId());
            assertEquals(exportedStart.getSpanId(), exportedWorker.getParentSpanId());
            assertEquals(exportedWorker.getSpanId(), child.getParentSpanId());
            assertFalse(Span.current().getSpanContext().isValid());
        }
    }

    @Test
    void missingOrMalformedContextDoesNotInheritAnUnrelatedThreadContext() {
        try (SdkTracerProvider provider = SdkTracerProvider.builder().build()) {
            WorkflowTracing tracing = new WorkflowTracing(OpenTelemetrySdk.builder()
                    .setTracerProvider(provider).build());
            Span unrelated = tracing.startSpan("unrelated", SpanKind.INTERNAL, Context.root());
            try (Scope scope = unrelated.makeCurrent()) {
                assertFalse(Span.fromContext(tracing.extractWorkflowContext(Map.of())).getSpanContext().isValid());
                Map<String, Object> malformed = Map.of(WorkflowTracing.WORKFLOW_CONTEXT,
                        Map.of(WorkflowTracing.TRACE_CONTEXT, Map.of("traceparent", "invalid")));
                assertFalse(Span.fromContext(tracing.extractWorkflowContext(malformed)).getSpanContext().isValid());
            } finally {
                unrelated.end();
            }
        }
    }
}
