package com.yogish.camunda.flowgateway;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class FlowGatewayApplication {

    public static void main(String[] args) {
        SpringApplication.run(
                FlowGatewayApplication.class, args
        );
    }
}
