package com.yogish.camunda.flowgateway;

import com.yogish.camunda.common.config.CamundaConfiguration;
import org.springframework.context.annotation.Import;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
@Import(CamundaConfiguration.class)
public class FlowGatewayApplication {

    public static void main(String[] args) {
        SpringApplication.run(
                FlowGatewayApplication.class, args
        );
    }
}
