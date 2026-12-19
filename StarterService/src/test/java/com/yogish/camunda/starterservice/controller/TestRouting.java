package com.yogish.camunda.starterservice.controller;

import com.yogish.camunda.starterservice.config.MessageRouting;
import java.util.Map;

public final class TestRouting {
    private TestRouting() {}

    public static final MessageRouting ROUTES = new MessageRouting(Map.of(
            "data-processing", "paymentReceived", "parallel-results", "paymentReceived",
            "claim-validation", "claimReceived"), "startMessage", "paymentReceived",
            "paymentApproved", "paymentSettled");
}
