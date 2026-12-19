package com.yogish.camunda.starterservice.config;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import java.util.Map;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties("ingestion")
public record MessageRouting(@NotEmpty Map<String, @NotBlank String> workflows,
                             @NotBlank String defaultStart,
                             @NotBlank String messageStart,
                             @NotBlank String approval,
                             @NotBlank String settlement) {
    public String forWorkflow(String workflowId) {
        return workflows.getOrDefault(workflowId.strip(), defaultStart);
    }
}
