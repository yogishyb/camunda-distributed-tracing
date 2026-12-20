package com.yogish.camunda.mailnotification;

import com.yogish.camunda.common.config.CamundaConfiguration;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Import;

@SpringBootApplication
@Import(CamundaConfiguration.class)
public class MailNotificationApplication {
    public static void main(String[] args) {
        SpringApplication.run(MailNotificationApplication.class, args);
    }
}
