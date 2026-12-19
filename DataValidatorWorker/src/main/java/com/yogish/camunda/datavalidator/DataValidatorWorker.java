package com.yogish.camunda.datavalidator;

import com.yogish.camunda.common.worker.AbstractJobHandler;
import com.yogish.camunda.common.exception.NonRetryableJobException;
import com.yogish.camunda.datavalidator.schema.DmnSchemaRegistry;
import com.yogish.camunda.datavalidator.schema.RegisteredSchema;
import com.yogish.camunda.datavalidator.schema.SchemaValidatorFactory;
import com.yogish.camunda.common.tracing.WorkflowTracing;
import io.opentelemetry.api.trace.SpanKind;
import io.camunda.client.CamundaClient;
import io.camunda.client.api.response.ActivatedJob;
import java.util.Map;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class DataValidatorWorker extends AbstractJobHandler {
    private final DmnSchemaRegistry registry;
    private final SchemaValidatorFactory validators;

    public DataValidatorWorker(CamundaClient client, @Value("${worker.job-type}") String jobType,
                               DmnSchemaRegistry registry, SchemaValidatorFactory validators, WorkflowTracing tracing) {
        super(client, jobType, tracing);
        this.registry = registry;
        this.validators = validators;
    }

    @Override
    protected Map<String, Object> doWork(ActivatedJob job) {
        Map<String, Object> variables = job.getVariablesAsMap();
        String clientCode = requiredString(variables, "clientCode", 128);
        String schemaId = requiredString(variables, "schemaId", 128);
        String payload = requiredString(variables, "payload", 262_144);
        RegisteredSchema schema = tracing().inSpan("dmn.schema.lookup", SpanKind.CLIENT,
                () -> registry.lookup(clientCode, schemaId, job.getTenantId()));
        tracing().inSpan("json.schema.validate", SpanKind.INTERNAL,
                () -> validators.getValidator(schema.schemaType()).validate(payload, schema.schema()));
        return Map.of("validated", true);
    }

    private static String requiredString(Map<String, Object> variables, String key, int maxLength) {
        if (!(variables.get(key) instanceof String value) || value.isBlank() || value.length() > maxLength) {
            throw new NonRetryableJobException("Invalid or missing workflow variable: " + key);
        }
        return value;
    }
}
