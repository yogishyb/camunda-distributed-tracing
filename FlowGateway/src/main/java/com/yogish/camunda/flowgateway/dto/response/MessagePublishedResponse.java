package com.yogish.camunda.flowgateway.dto.response;

/** Broker acknowledgement, not a guarantee that a subscription matched. */
public record MessagePublishedResponse(String messageId, String messageKey) {}
