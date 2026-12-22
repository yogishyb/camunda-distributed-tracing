package com.yogish.camunda.flowgateway.dto;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

public record StartRequest(@NotBlank String workflowName, String workflowVersion,
                           @NotNull @Valid MessageRequest incomingMessage) {}
