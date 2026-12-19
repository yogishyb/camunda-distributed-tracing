package com.yogish.camunda.starterservice.tracing;

import com.yogish.camunda.common.tracing.WorkflowTracing;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

@Component
public class WorkflowTraceFilter extends OncePerRequestFilter {
    private final WorkflowTracing tracing;

    public WorkflowTraceFilter(WorkflowTracing tracing) {
        this.tracing = tracing;
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        return !"POST".equals(request.getMethod())
                || !(request.getRequestURI().equals(request.getContextPath() + "/start")
                || request.getRequestURI().equals(request.getContextPath() + "/start/file")
                || request.getRequestURI().equals(request.getContextPath() + "/messages/approval")
                || request.getRequestURI().equals(request.getContextPath() + "/messages/settlement")
                || request.getRequestURI().equals(request.getContextPath() + "/messages/start"));
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response,
                                    FilterChain chain) throws ServletException, IOException {
        Map<String, String> carrier = new HashMap<>();
        for (String header : new String[]{"traceparent", "tracestate"}) {
            String value = request.getHeader(header);
            if (value != null) {
                carrier.put(header, value);
            }
        }

        Context parent = tracing.extract(carrier);
        String route = request.getRequestURI().substring(request.getContextPath().length());
        Span span = tracing.startSpan("POST " + route, SpanKind.SERVER, parent);
        span.setAttribute("http.request.method", "POST");
        span.setAttribute("http.route", route);
        response.setHeader("X-Trace-Id", span.getSpanContext().getTraceId());
        try (Scope scope = span.makeCurrent()) {
            chain.doFilter(request, response);
        } catch (IOException | ServletException | RuntimeException | Error failure) {
            WorkflowTracing.recordFailure(span, failure);
            throw failure;
        } finally {
            span.setAttribute("http.response.status_code", response.getStatus());
            if (response.getStatus() >= 500) {
                span.setStatus(StatusCode.ERROR);
            }
            span.end();
        }
    }
}
