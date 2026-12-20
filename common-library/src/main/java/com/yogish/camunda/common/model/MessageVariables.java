package com.yogish.camunda.common.model;

/** Catch events map this temporary input to their own MESSAGES_DATA slot. */
public record MessageVariables(InboundMessage ingestionMessage) {}
