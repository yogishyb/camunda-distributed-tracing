package com.yogish.camunda.mailnotification;

import com.yogish.camunda.common.tracing.WorkflowTracing;
import com.yogish.camunda.common.worker.AbstractJobHandler;
import com.yogish.camunda.common.worker.WorkerContext;
import com.yogish.camunda.mailnotification.service.EmailService;
import io.camunda.client.CamundaClient;
import java.time.Duration;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.mail.MailAuthenticationException;
import org.springframework.stereotype.Component;

@Component
public class MailNotificationWorker extends AbstractJobHandler<NotificationInput, NotificationOutput> {
    private final EmailService emailService;

    public MailNotificationWorker(CamundaClient client,
                                  @Value("${worker.job-type}") String jobType,
                                  WorkflowTracing tracing,
                                  EmailService emailService) {
        super(client, jobType, tracing, NotificationInput.class);
        this.emailService = emailService;
    }

    @Override
    protected Duration retryBackoff(Exception failure) {
        return failure instanceof MailAuthenticationException
                ? emailService.authenticationBackoff() : super.retryBackoff(failure);
    }

    @Override
    protected NotificationOutput doWork(NotificationInput input, WorkerContext context) {

        emailService.sendEmail(
                input.to(),
                input.subject(),
                input.body()
        );
        System.getLogger(getClass().getName()).log(System.Logger.Level.INFO,
                "SMTP accepted notification for process instance {0}", context.instanceKey());
        return new NotificationOutput("SIMULATED");
    }
}
