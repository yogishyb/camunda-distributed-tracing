package com.yogish.camunda.starterservice;

import com.yogish.camunda.common.config.CamundaConfiguration;
import com.yogish.camunda.starterservice.config.MessageRouting;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Import;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
@EnableConfigurationProperties(MessageRouting.class)
@Import(CamundaConfiguration.class)
public class StarterServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(
                StarterServiceApplication.class, args
        );
    }
}
