package com.yogish.camunda.starterservice.dto.response;

/** Broker acknowledgement, not a guarantee that a subscription matched. */
public record MessagePublishedResponse(String messageId, String messageKey) {}
