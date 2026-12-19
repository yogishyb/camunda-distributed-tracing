package com.yogish.camunda.common.tracing;

import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import io.opentelemetry.context.propagation.TextMapGetter;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Supplier;

/**
 * Trace context transport for workflow boundaries, independent of HTTP and Kafka.
 */
public final class WorkflowTracing {
    public static final String WORKFLOW_CONTEXT = "workflowContext";
    public static final String TRACE_CONTEXT = "traceContext";
    private static final W3CTraceContextPropagator PROPAGATOR = W3CTraceContextPropagator.getInstance();
    private static final TextMapGetter<Map<String, String>> GETTER = new TextMapGetter<>() {
        @Override
        public Iterable<String> keys(Map<String, String> carrier) {
            return carrier.keySet();
        }

        @Override
        public String get(Map<String, String> carrier, String key) {
            return carrier == null ? null : carrier.get(key);
        }
    };

    private final Tracer tracer;

    public WorkflowTracing(OpenTelemetry openTelemetry) {
        this.tracer = openTelemetry.getTracer("com.yogish.camunda.workflow");
    }

    public Span startSpan(String name, SpanKind kind, Context parent) {
        return tracer.spanBuilder(name).setSpanKind(kind).setParent(parent).startSpan();
    }

    public Context extract(Map<String, String> carrier) {
        return PROPAGATOR.extract(Context.root(), carrier, GETTER);
    }

    /**
     * Called only when starting a process. Intermediate messages and job completion
     * variables must not write this reserved root variable.
     */
    public Map<String, Object> createWorkflowContext() {
        Map<String, String> carrier = new HashMap<>();
        PROPAGATOR.inject(Context.current(), carrier, Map::put);
        return Map.of(TRACE_CONTEXT, Map.copyOf(carrier));
    }

    public Context extractWorkflowContext(Map<String, Object> variables) {
        if (variables == null
                || !(variables.get(WORKFLOW_CONTEXT) instanceof Map<?, ?> context)
                || !(context.get(TRACE_CONTEXT) instanceof Map<?, ?> trace)) {
            return Context.root();
        }
        Map<String, String> carrier = new HashMap<>();
        for (String header : new String[]{"traceparent", "tracestate"}) {
            if (trace.get(header) instanceof String value) {
                carrier.put(header, value);
            }
        }
        return extract(carrier);
    }

    public <T> T inSpan(String name, SpanKind kind, Supplier<T> work) {
        Span span = startSpan(name, kind, Context.current());
        try (Scope scope = span.makeCurrent()) {
            return work.get();
        } catch (RuntimeException | Error failure) {
            recordFailure(span, failure);
            throw failure;
        } finally {
            span.end();
        }
    }

    public void inSpan(String name, SpanKind kind, Runnable work) {
        inSpan(name, kind, () -> {
            work.run();
            return null;
        });
    }

    public static void recordFailure(Span span, Throwable failure) {
        String errorType = failure.getClass().getName();
        // Avoid exporting payment data which may appear in exception messages.
        span.setStatus(StatusCode.ERROR);
        span.setAttribute("error.type", errorType);
        span.addEvent("exception", Attributes.of(AttributeKey.stringKey("exception.type"), errorType));
    }
}
