package com.yogish.camunda.mailnotification;

import com.yogish.camunda.common.tracing.WorkflowTracing;
import com.yogish.camunda.common.worker.WorkerContext;
import com.yogish.camunda.mailnotification.service.EmailService;
import io.camunda.client.CamundaClient;
import io.opentelemetry.api.OpenTelemetry;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;

@SpringBootTest
class MailNotificationWorkerTest {

    @Autowired
    EmailService emailService;

    @Test
    void returnsOnlyTheTypedResult() {
        MailNotificationWorker worker = new MailNotificationWorker(
                mock(CamundaClient.class),
                "example",
                new WorkflowTracing(OpenTelemetry.noop()),
                mock(EmailService.class)

        );
        assertEquals(new NotificationOutput("SIMULATED"), worker.doWork(
                new NotificationInput("yogishayb2@mail.com","test"," hello "), new WorkerContext(null, 1L, Map.of())));
    }


    @Test
    void senMail() {


        MailNotificationWorker worker = new MailNotificationWorker(mock(CamundaClient.class),
                "example",
                new WorkflowTracing(OpenTelemetry.noop()),
                emailService

        );

        List<String> list  = new ArrayList<>(List.of());

        NotificationInput notificationInput =  new NotificationInput("yogishyb@proton.me","test"," hello ");


        worker.doWork(notificationInput, new WorkerContext("",122,Map.of()));

    }
}
