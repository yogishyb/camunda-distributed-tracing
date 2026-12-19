package com.yogish.camunda.datavalidator;

import com.yogish.camunda.common.AbstractJobHandler;
import io.camunda.client.CamundaClient;
import io.camunda.client.api.response.ActivatedJob;
import java.util.Map;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class DataValidatorWorker extends AbstractJobHandler {
    public DataValidatorWorker(CamundaClient client, @Value("${worker.job-type}") String jobType) {
        super(client, jobType);
    }

    @Override
    protected Map<String, Object> doWork(ActivatedJob job) {
        if (!(job.getVariablesAsMap().get("payload") instanceof String value) || value.isBlank()) {
            throw new IllegalArgumentException("Missing payload");
        }
        return Map.of("validated", true);
    }
}
