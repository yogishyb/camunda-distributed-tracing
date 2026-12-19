package com.yogish.camunda.common.tracing;

import com.yogish.camunda.common.model.TraceContext;
import com.yogish.camunda.common.model.WorkflowContext;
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
    public WorkflowContext createWorkflowContext() {
        Map<String, String> carrier = new HashMap<>();
        PROPAGATOR.inject(Context.current(), carrier, Map::put);
        return new WorkflowContext(new TraceContext(carrier.get("traceparent"), carrier.get("tracestate")));
    }

    public Context extractWorkflowContext(WorkflowContext context) {
        if (context == null || context.traceContext() == null || context.traceContext().traceparent() == null) {
            return Context.root();
        }
        TraceContext trace = context.traceContext();
        Map<String, String> carrier = new HashMap<>();
        carrier.put("traceparent", trace.traceparent());
        if (trace.tracestate() != null) {
            carrier.put("tracestate", trace.tracestate());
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
