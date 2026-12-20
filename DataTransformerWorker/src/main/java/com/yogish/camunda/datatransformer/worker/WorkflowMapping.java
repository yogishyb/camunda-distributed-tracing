package com.yogish.camunda.datatransformer.worker;

import com.fasterxml.jackson.databind.JsonNode;
import com.schibsted.spt.data.jslt.Parser;
import com.yogish.camunda.common.exception.NonRetryableJobException;
import java.io.StringReader;
import java.util.Map;

record WorkflowMapping(String name, String version, String expression) {
    static WorkflowMapping resolve(Map<String, String> headers) {
        return new WorkflowMapping(required(headers, "mappingName"),
                required(headers, "mappingVersion"), required(headers, "mappingExpression"));
    }

    private static String required(Map<String, String> headers, String key) {
        String value = headers.get(key);
        if (value == null || value.isBlank()) {
            throw new NonRetryableJobException("Missing " + key);
        }
        return value.strip();
    }

    JsonNode apply(JsonNode source) {
        JsonNode result;
        try {
            result = new Parser(new StringReader(expression))
                    .withResourceResolver(resource -> {
                        throw new IllegalArgumentException("Imports disabled");
                    }).compile().apply(source);
        } catch (RuntimeException invalid) {
            throw new NonRetryableJobException("JSLT failed for " + name + " v" + version);
        }
        if (result == null || result.isNull() || result.isMissingNode()) {
            throw new NonRetryableJobException("Mapping returned no value");
        }
        return result;
    }
}
