package com.yogish.camunda.common.model;

/** Catch events map this temporary input to their own messageData slot. */
public record MessageVariables(InboundMessage ingestionMessage) {}
