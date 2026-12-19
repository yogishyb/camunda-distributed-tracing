package com.yogish.camunda.starterservice;


import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.context.Scope;
import io.opentelemetry.exporter.otlp.http.trace.OtlpHttpSpanExporter;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.resources.Resource;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.export.BatchSpanProcessor;

public class WebhookTracingDemo {

    public static void main(String[] args) throws Exception {

        OtlpHttpSpanExporter exporter =
                OtlpHttpSpanExporter.builder()
                        .setEndpoint("http://localhost:4318/v1/traces")
                        .build();

        Resource resource = Resource.getDefault().merge(
                Resource.create(
                        Attributes.builder()
                                .put("service.name", "webhook-service")
                                .put("service.version", "1.0.0")
                                .build()
                )
        );

        SdkTracerProvider tracerProvider =
                SdkTracerProvider.builder()
                        .setResource(resource)
                        .addSpanProcessor(
                                BatchSpanProcessor.builder(exporter).build()
                        )
                        .build();

        try (OpenTelemetrySdk openTelemetry =
                     OpenTelemetrySdk.builder()
                             .setTracerProvider(tracerProvider)
                             .build()) {

            Tracer tracer = openTelemetry.getTracer("webhook-demo");

            deliverWebhook(tracer);
        }
    }

    private static void deliverWebhook(Tracer tracer) throws Exception {

        Span span = tracer.spanBuilder("deliver-webhook")
                .setAttribute("delivery.id", "DEL-001")
                .setAttribute("event.id", "EVT-001")
                .setAttribute("delivery.attempt", 1L)
                .startSpan();

        try (Scope scope = span.makeCurrent()) {

            System.out.println(
                    "Trace ID: " + span.getSpanContext().getTraceId()
            );

            validatePayload(tracer);
            sendHttpRequest(tracer);
            updateDeliveryStatus(tracer);

            span.setStatus(StatusCode.OK);

        } catch (Exception e) {
            span.recordException(e);
            span.setStatus(StatusCode.ERROR);
            throw e;
        } finally {
            span.end();
        }
    }

    private static void validatePayload(Tracer tracer) throws Exception {
        Span span = tracer.spanBuilder("validate-payload").startSpan();

        try (Scope scope = span.makeCurrent()) {
            Thread.sleep(100);
            span.setAttribute("payload.valid", true);
        } finally {
            span.end();
        }
    }

    private static void sendHttpRequest(Tracer tracer) throws Exception {
        Span span = tracer.spanBuilder("send-http-request").startSpan();

        try (Scope scope = span.makeCurrent()) {
            Thread.sleep(300);
            span.setAttribute("http.request.method", "POST");
            span.setAttribute("http.response.status_code", 200L);
        } finally {
            span.end();
        }
    }

    private static void updateDeliveryStatus(Tracer tracer) throws Exception {
        Span span = tracer.spanBuilder("update-delivery-status").startSpan();

        try (Scope scope = span.makeCurrent()) {
            Thread.sleep(50);
            span.setAttribute("delivery.status", "SUCCESS");
        } finally {
            span.end();
        }
    }
}

