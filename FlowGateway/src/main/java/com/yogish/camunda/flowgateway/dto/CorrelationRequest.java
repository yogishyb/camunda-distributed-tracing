package com.yogish.camunda.flowgateway.dto;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.PositiveOrZero;

public record CorrelationRequest(@NotBlank String correlationKey, @PositiveOrZero long ttlSeconds,
                                 @NotNull @Valid MessageRequest incomingMessage) {}
