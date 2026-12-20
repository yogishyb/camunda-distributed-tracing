package com.yogish.camunda.starterservice.dto.response;

public record InstanceStartResponseDto(String instanceId, String workflowName, int workflowVersion) {}
