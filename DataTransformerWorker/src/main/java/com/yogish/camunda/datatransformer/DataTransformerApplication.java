package com.yogish.camunda.datatransformer;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication(scanBasePackages = "com.yogish.camunda")
public class DataTransformerApplication {
    public static void main(String[] args) {
        SpringApplication.run(DataTransformerApplication.class, args);
    }
}
