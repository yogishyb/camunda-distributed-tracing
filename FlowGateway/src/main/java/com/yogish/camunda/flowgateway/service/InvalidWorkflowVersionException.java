package com.yogish.camunda.flowgateway.service;

public class InvalidWorkflowVersionException extends RuntimeException {
    public InvalidWorkflowVersionException() {
        super("Expected LATEST or a positive version");
    }
}
