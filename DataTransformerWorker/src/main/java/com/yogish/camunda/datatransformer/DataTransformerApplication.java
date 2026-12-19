package com.yogish.camunda.datatransformer;

import com.yogish.camunda.common.CamundaConfiguration;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Import;

@SpringBootApplication(
        scanBasePackages = {"com.yogish.camunda"}
)

public class DataTransformerApplication {
    public static void main(String[] args) {
        SpringApplication.run(DataTransformerApplication.class, args);
    }
}
