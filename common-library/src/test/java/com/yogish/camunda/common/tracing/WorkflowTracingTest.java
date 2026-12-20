package com.yogish.camunda.common.tracing;

import com.yogish.camunda.common.model.*;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class WorkflowTracingTest {

    @Test
    void propagatesAcrossIndependentSdks() {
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
            WorkflowContext variables;
            try (Scope scope = producer.makeCurrent()) {
                variables = starter.createWorkflowContext();
            } finally {
                producer.end();
            }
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
                assertFalse(Span.fromContext(tracing.extractWorkflowContext(null)).getSpanContext().isValid());
                WorkflowContext malformed = new WorkflowContext(new TraceContext("invalid", null));
                assertFalse(Span.fromContext(tracing.extractWorkflowContext(malformed)).getSpanContext().isValid());
            } finally {
                unrelated.end();
            }
        }
    }
}
