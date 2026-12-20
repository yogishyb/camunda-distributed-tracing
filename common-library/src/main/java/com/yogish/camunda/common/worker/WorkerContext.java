package com.yogish.camunda.common.worker;

import java.util.Map;

public record WorkerContext(String tenantId, long instanceKey, Map<String, String> bpmnHeaders) {}
