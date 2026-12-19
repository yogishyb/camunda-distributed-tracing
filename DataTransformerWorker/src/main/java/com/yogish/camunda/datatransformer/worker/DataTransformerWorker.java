package com.yogish.camunda.datatransformer.worker;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.TextNode;
import com.yogish.camunda.common.exception.NonRetryableJobException;
import com.yogish.camunda.common.tracing.WorkflowTracing;
import com.yogish.camunda.common.worker.AbstractJobHandler;
import com.yogish.camunda.common.worker.WorkerContext;
import io.camunda.client.CamundaClient;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class DataTransformerWorker extends AbstractJobHandler<TransformationInput, TransformationOutput> {
    public DataTransformerWorker(CamundaClient client, @Value("${worker.job-type}") String jobType, WorkflowTracing tracing) {
        super(client, jobType, tracing, TransformationInput.class);
    }

    @Override
    protected TransformationOutput doWork(TransformationInput input, WorkerContext context) {
        JsonNode payload = input.payload();
        if (payload == null || payload.isNull()) {
            throw new NonRetryableJobException("Missing payload");
        }
        var headers = context.headers();
        if (!headers.containsKey("mappingName") && !headers.containsKey("mappingVersion")
                && !headers.containsKey("mappingExpression")) {
            if (!payload.isTextual()) {
                throw new NonRetryableJobException("Legacy transformation requires text");
            }
            return new TransformationOutput(TextNode.valueOf(payload.textValue().strip()
                    .toUpperCase(java.util.Locale.ROOT)));
        }
        return new TransformationOutput(WorkflowMapping.resolve(headers).apply(payload));
    }
}
