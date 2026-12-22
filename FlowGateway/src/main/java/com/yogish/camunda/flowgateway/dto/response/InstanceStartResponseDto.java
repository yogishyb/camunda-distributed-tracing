package com.yogish.camunda.flowgateway.dto.response;

public record InstanceStartResponseDto(String instanceId, String workflowName, int workflowVersion) {}
