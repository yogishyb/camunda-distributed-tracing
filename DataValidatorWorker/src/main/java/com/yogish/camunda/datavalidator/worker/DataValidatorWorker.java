package com.yogish.camunda.datavalidator.worker;

import com.yogish.camunda.datavalidator.model.ValidatorConfig;
import com.yogish.camunda.datavalidator.model.ValidationOutput;

import com.yogish.camunda.common.exception.NonRetryableJobException;
import com.yogish.camunda.common.tracing.WorkflowTracing;
import com.yogish.camunda.common.worker.AbstractJobHandler;
import com.yogish.camunda.common.worker.WorkerContext;
import com.yogish.camunda.datavalidator.schema.DmnSchemaRegistry;
import com.yogish.camunda.datavalidator.schema.RegisteredSchema;
import com.yogish.camunda.datavalidator.schema.SchemaValidatorFactory;
import io.camunda.client.CamundaClient;
import io.opentelemetry.api.trace.SpanKind;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Slf4j
@Component
public class DataValidatorWorker extends AbstractJobHandler<ValidatorConfig, ValidationOutput> {
    private final DmnSchemaRegistry registry;
    private final SchemaValidatorFactory validators;

    public DataValidatorWorker(CamundaClient client, @Value("${worker.job-type}") String jobType,
                               DmnSchemaRegistry registry, SchemaValidatorFactory validators, WorkflowTracing tracing) {
        super(client, jobType, tracing, ValidatorConfig.class);
        this.registry = registry;
        this.validators = validators;
    }

    @Override
    protected ValidationOutput doWork(ValidatorConfig input, WorkerContext context) {
        String dmnTableName = context.bpmnHeaders().get("dmnTableName");
        if (dmnTableName == null || dmnTableName.isBlank()) {
            throw new NonRetryableJobException("Missing dmnTableName task header");
        }
        if (input.payloadToValidate() == null || input.payloadToValidate().isBlank()
                || input.payloadToValidate().getBytes(java.nio.charset.StandardCharsets.UTF_8).length > 262_144) {
            throw new NonRetryableJobException("Invalid workerConfig.payloadToValidate");
        }
        if (input.dmnLookupParameters() == null || input.dmnLookupParameters().isEmpty()
                || input.dmnLookupParameters().values().stream().anyMatch(value ->
                    value == null || value.isNull() || value.isTextual() && value.asText().isBlank())) {
            throw new NonRetryableJobException("Invalid workerConfig.dmnLookupParameters");
        }
        RegisteredSchema schema = tracing().inSpan("dmn.schema.lookup", SpanKind.CLIENT,
                () -> registry.lookup(dmnTableName.strip(), input.dmnLookupParameters(), context.tenantId()));
        tracing().inSpan("json.schema.validate", SpanKind.INTERNAL,
                () -> validators.getValidator(schema.schemaType()).validate(input.payloadToValidate(), schema.schema()));
        return new ValidationOutput(true, schema.schemaType());
    }
}
