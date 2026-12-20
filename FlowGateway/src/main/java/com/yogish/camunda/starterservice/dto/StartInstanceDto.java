package com.yogish.camunda.starterservice.dto;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import lombok.Data;
import org.springframework.web.multipart.MultipartFile;

@Data
public class StartInstanceDto {

    @NotBlank
    private String workflowName;

    @NotBlank
    @Size(max = 65536)
    @Schema(description = "JSON object of message attributes. Use {} when none are needed.",
            example = "{\"tenantId\":\"ACME\",\"revision\":2}")
    private String attributes;

    @Schema(
            defaultValue = "LATEST",
            example = "LATEST"
    )
    private String workflowVersion;

    private MultipartFile payloadFile;
}
