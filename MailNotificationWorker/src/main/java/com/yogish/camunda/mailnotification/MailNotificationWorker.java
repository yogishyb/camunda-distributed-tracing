package com.yogish.camunda.mailnotification;

import com.yogish.camunda.common.tracing.WorkflowTracing;
import com.yogish.camunda.common.worker.AbstractJobHandler;
import com.yogish.camunda.common.worker.WorkerContext;
import com.yogish.camunda.mailnotification.service.EmailService;
import com.yogish.camunda.mailnotification.service.UncertainMailDeliveryException;
import com.yogish.camunda.common.exception.NonRetryableJobException;
import org.springframework.scheduling.annotation.Scheduled;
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

    /** The scheduler owns admission changes; never close a worker from its own callback. */
    @Scheduled(fixedDelayString = "${worker.smtp-circuit-check-interval:1000}")
    public void reconcileAdmission() {
        if (emailService.circuitOpen()) {
            pauseWorker();
            emailService.probeIfDue();
        }
        if (!emailService.circuitOpen()) registerWorker();
    }

    @Override
    protected Duration retryBackoff(Exception failure) {
        if (emailService.circuitOpen()) return emailService.circuitBackoff();
        return failure instanceof MailAuthenticationException
                ? emailService.authenticationBackoff() : super.retryBackoff(failure);
    }

    @Override
    protected NotificationOutput doWork(NotificationInput input, WorkerContext context) {

        try {
            emailService.sendEmail(input.to(), input.subject(), input.body());
        } catch (UncertainMailDeliveryException failure) {
            throw new NonRetryableJobException("SMTP delivery outcome uncertain; verify before retrying");
        }
        System.getLogger(getClass().getName()).log(System.Logger.Level.INFO,
                "SMTP accepted notification for process instance {0}", context.instanceKey());
        return new NotificationOutput("SIMULATED");
    }
}
