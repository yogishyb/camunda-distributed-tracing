package com.yogish.camunda.datatransformer.worker;

import com.yogish.camunda.common.AbstractJobHandler;
import io.camunda.client.CamundaClient;
import io.camunda.client.api.response.ActivatedJob;
import java.util.Map;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class DataTransformerWorker extends AbstractJobHandler {
    public DataTransformerWorker(CamundaClient client, @Value("${worker.job-type}") String jobType) {
        super(client, jobType);
    }

    @Override
    protected Map<String, Object> doWork(ActivatedJob job) {
        String payload = (String) job.getVariablesAsMap().get("payload");
        return Map.of("transformedPayload", payload.strip().toUpperCase(java.util.Locale.ROOT));
    }
}
