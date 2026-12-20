package com.yogish.camunda.starterservice;

import com.yogish.camunda.common.config.CamundaConfiguration;
import org.springframework.context.annotation.Import;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
@Import(CamundaConfiguration.class)
public class StarterServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(
                StarterServiceApplication.class, args
        );
    }
}
