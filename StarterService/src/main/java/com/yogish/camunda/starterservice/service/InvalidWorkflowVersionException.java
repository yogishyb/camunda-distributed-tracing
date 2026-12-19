package com.yogish.camunda.starterservice.service;

public class InvalidWorkflowVersionException extends RuntimeException {
    public InvalidWorkflowVersionException() {
        super("Expected LATEST or a positive version");
    }
}
