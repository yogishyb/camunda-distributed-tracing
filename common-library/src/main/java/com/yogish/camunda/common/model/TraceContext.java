package com.yogish.camunda.common.model;

public record TraceContext(String traceparent, String tracestate) {}
