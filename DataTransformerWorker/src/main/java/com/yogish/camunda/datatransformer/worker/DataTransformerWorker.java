package com.yogish.camunda.datatransformer.worker;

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
        if (input.payload() == null) {
            throw new NonRetryableJobException("Missing payload");
        }
        return new TransformationOutput(input.payload().strip().toUpperCase(java.util.Locale.ROOT));
    }
}
