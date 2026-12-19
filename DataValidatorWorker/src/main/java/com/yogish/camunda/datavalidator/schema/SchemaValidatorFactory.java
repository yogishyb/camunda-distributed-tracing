package com.yogish.camunda.datavalidator.schema;

import com.yogish.camunda.common.exception.NonRetryableJobException;
import java.util.Map;
import org.springframework.stereotype.Component;

@Component
public class SchemaValidatorFactory {
    private final Map<String, SchemaValidator> validators;

    public SchemaValidatorFactory(JsonSchemaValidator jsonValidator) {
        validators = Map.of("JSON", jsonValidator);
    }

    public SchemaValidator getValidator(String schemaType) {
        SchemaValidator validator = validators.get(schemaType);
        if (validator == null) {
            throw new NonRetryableJobException("Unsupported schema type");
        }
        return validator;
    }
}
