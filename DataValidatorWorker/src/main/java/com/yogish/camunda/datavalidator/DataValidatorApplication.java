package com.yogish.camunda.datavalidator;

import com.yogish.camunda.common.config.CamundaConfiguration;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Import;

@SpringBootApplication
@Import(CamundaConfiguration.class)
public class DataValidatorApplication {
    public static void main(String[] args) {
        SpringApplication.run(DataValidatorApplication.class, args);
    }
}
