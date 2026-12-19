package com.yogish.camunda.datatransformer.worker;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.yogish.camunda.common.worker.JobVariables;
import io.camunda.client.api.response.ActivatedJob;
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

    private static final ObjectMapper JSON = new ObjectMapper();

    @Override
    protected TransformationInput readInput(ActivatedJob job, JobVariables variables, WorkerContext context) {
        return switch (context.headers().getOrDefault("inputMode", "MAPPED_INPUT")) {
            case "MAPPED_INPUT" -> super.readInput(job, variables, context);
            case "WORKFLOW_STATE" -> {
                if (variables == null) {
                    throw new NonRetryableJobException("Invalid workflow variables");
                }
                try {
                    JsonNode root = JSON.readTree(job.getVariables());
                    if (!(root instanceof ObjectNode state)) {
                        throw new NonRetryableJobException("Expected a workflow object");
                    }
                    state.retain("workflowContext", "messageData", "workerOutputData", "decisions");
                    yield new TransformationInput(state);
                } catch (JsonProcessingException invalid) {
                    throw new NonRetryableJobException("Invalid workflow JSON");
                }
            }
            default -> throw new NonRetryableJobException("Unknown transformer inputMode");
        };
    }

    @Override
    protected TransformationOutput doWork(TransformationInput input, WorkerContext context) {
        JsonNode payload = input.payload();
        if (payload == null || payload.isNull()) {
            throw new NonRetryableJobException("Missing payload");
        }
        var headers = context.headers();
        if (!"WORKFLOW_STATE".equals(headers.get("inputMode"))
                && !headers.containsKey("mappingName") && !headers.containsKey("mappingVersion")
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
