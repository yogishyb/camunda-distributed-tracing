package com.yogish.camunda.datatransformer.worker;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.yogish.camunda.common.worker.JobVariables;
import io.camunda.client.api.response.ActivatedJob;
import com.yogish.camunda.common.exception.NonRetryableJobException;
import com.yogish.camunda.common.tracing.WorkflowTracing;
import com.yogish.camunda.common.worker.AbstractJobHandler;
import com.yogish.camunda.common.worker.WorkerContext;
import io.camunda.client.CamundaClient;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
@Slf4j
@Component
public class DataTransformerWorker extends AbstractJobHandler<TransformationInput, TransformationOutput> {
    public DataTransformerWorker(CamundaClient client, @Value("${worker.job-type}") String jobType, WorkflowTracing tracing) {
        super(client, jobType, tracing, TransformationInput.class);
    }

    private static final ObjectMapper JSON = new ObjectMapper();

    @Override
    protected TransformationInput readInput(ActivatedJob job, JobVariables variables, WorkerContext context) {
        if (variables == null) {
            throw new NonRetryableJobException("Invalid workflow variables");
        }
        try {
            JsonNode root = JSON.readTree(job.getVariables());
            if (!(root instanceof ObjectNode state)) {
                throw new NonRetryableJobException("Expected a workflow object");
            }
            state.retain("workflowContext", "MESSAGES_DATA", "workerOutputData", "decisions");
            return new TransformationInput(state);
        } catch (JsonProcessingException invalid) {
            throw new NonRetryableJobException("Invalid workflow JSON");
        }
    }

    @Override
    protected TransformationOutput doWork(TransformationInput input, WorkerContext context) {
        return new TransformationOutput(WorkflowMapping.resolve(context.bpmnHeaders()).apply(input.state()));
    }
}
