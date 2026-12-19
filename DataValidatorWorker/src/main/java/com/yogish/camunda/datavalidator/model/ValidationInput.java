package com.yogish.camunda.datavalidator.model;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.Map;

public record ValidationInput(String payloadToValidate, Map<String, JsonNode> dmnLookupParameters) {}
