package com.yogish.camunda.flowstudio;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
@SpringBootApplication
@org.springframework.boot.context.properties.EnableConfigurationProperties(WorkerCatalogProperties.class)
public class FlowStudioApplication {
    public static void main(String[] args) { SpringApplication.run(FlowStudioApplication.class,args); }
}
