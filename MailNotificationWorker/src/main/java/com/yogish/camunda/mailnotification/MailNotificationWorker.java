package com.yogish.camunda.mailnotification;

import com.yogish.camunda.common.tracing.WorkflowTracing;
import com.yogish.camunda.common.worker.AbstractJobHandler;
import com.yogish.camunda.common.worker.WorkerContext;
import io.camunda.client.CamundaClient;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class MailNotificationWorker extends AbstractJobHandler<NotificationInput, NotificationOutput> {
    public MailNotificationWorker(CamundaClient client, @Value("${worker.job-type}") String jobType, WorkflowTracing tracing) {
        super(client, jobType, tracing, NotificationInput.class);
    }

    @Override
    protected NotificationOutput doWork(NotificationInput input, WorkerContext context) {
        System.getLogger(getClass().getName()).log(System.Logger.Level.INFO,
                "Simulated mail notification for process instance {0}", context.instanceKey());
        return new NotificationOutput("SIMULATED");
    }
}
