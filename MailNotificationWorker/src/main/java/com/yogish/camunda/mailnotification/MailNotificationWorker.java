package com.yogish.camunda.mailnotification;

import com.yogish.camunda.common.AbstractJobHandler;
import io.camunda.client.CamundaClient;
import io.camunda.client.api.response.ActivatedJob;
import java.util.Map;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class MailNotificationWorker extends AbstractJobHandler {
    public MailNotificationWorker(CamundaClient client, @Value("${worker.job-type}") String jobType) {
        super(client, jobType);
    }

    @Override
    protected Map<String, Object> doWork(ActivatedJob job) {
        System.getLogger(getClass().getName()).log(System.Logger.Level.INFO,
                "Simulated mail notification for process instance {0}", job.getProcessInstanceKey());
        return Map.of("mailStatus", "SIMULATED");
    }
}
