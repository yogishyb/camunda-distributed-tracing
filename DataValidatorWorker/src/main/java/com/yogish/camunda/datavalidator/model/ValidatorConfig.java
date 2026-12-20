package com.yogish.camunda.datavalidator.model;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.Map;

public record ValidatorConfig(String payloadToValidate, Map<String, JsonNode> dmnLookupParameters) {}
