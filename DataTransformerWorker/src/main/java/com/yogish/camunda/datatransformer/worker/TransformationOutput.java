package com.yogish.camunda.datatransformer.worker;

import com.fasterxml.jackson.databind.JsonNode;

public record TransformationOutput(JsonNode transformedPayload) {}
