package com.yogish.camunda.mailnotification;

import com.yogish.camunda.common.tracing.WorkflowTracing;
import com.yogish.camunda.common.worker.AbstractJobHandler;
import com.yogish.camunda.common.worker.WorkerContext;
import com.yogish.camunda.mailnotification.service.EmailService;
import io.camunda.client.CamundaClient;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class MailNotificationWorker extends AbstractJobHandler<NotificationInput, NotificationOutput> {
    private final WorkflowTracing tracing;

    @Autowired
    private final EmailService emailService;

    public MailNotificationWorker(CamundaClient client,
                                  @Value("${worker.job-type}") String jobType,
                                  WorkflowTracing tracing,
                                  EmailService emailService

    ) {

        super(client, jobType, tracing, NotificationInput.class);
        this.emailService = emailService;
        this.tracing = tracing;
    }

    @Override
    protected NotificationOutput doWork(NotificationInput input, WorkerContext context) {

        emailService.sendEmail(
                input.to(),
                input.subject(),
                input.body()
        );
        System.getLogger(getClass().getName()).log(System.Logger.Level.INFO,
                "Simulated mail notification for process instance {0}", context.instanceKey());
        return new NotificationOutput("SIMULATED");
    }
}
