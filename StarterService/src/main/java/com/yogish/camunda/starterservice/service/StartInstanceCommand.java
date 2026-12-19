package com.yogish.camunda.starterservice.service;

/** Input to the application service, independent of multipart HTTP transport. */
public record StartInstanceCommand(String workflowName, String workflowVersion,
                                   String clientCode, String schemaId, String payload) {}
