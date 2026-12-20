package com.yogish.camunda.flowconfig;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.cloud.config.server.EnableConfigServer;
@EnableConfigServer
@SpringBootApplication
public class FlowConfigApplication {
    public static void main(String[] args) {
        SpringApplication.run(FlowConfigApplication.class, args);
    }
}
