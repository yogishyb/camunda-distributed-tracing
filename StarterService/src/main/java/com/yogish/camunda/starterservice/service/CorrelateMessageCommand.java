package com.yogish.camunda.starterservice.service;

import com.yogish.camunda.common.model.InboundMessage;
import java.time.Duration;

public record CorrelateMessageCommand(String correlationKey, Duration timeToLive, InboundMessage incomingMessage) {}
