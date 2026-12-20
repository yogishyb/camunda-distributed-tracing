package com.yogish.camunda.common.model;

import com.fasterxml.jackson.annotation.JsonInclude;

public record WorkflowContext(TraceContext traceContext,
        @JsonInclude(JsonInclude.Include.NON_NULL) Origin inboundProfile) {
    public record Origin(String transport, long id, String name) {}

    public WorkflowContext(TraceContext traceContext) {
        this(traceContext, null);
    }

    public WorkflowContext withOrigin(Origin origin) {
        return new WorkflowContext(traceContext, origin);
    }
}
