package com.yogish.camunda.datavalidator.schema;

public interface SchemaValidator {
    void validate(String payload, String schema);
}
