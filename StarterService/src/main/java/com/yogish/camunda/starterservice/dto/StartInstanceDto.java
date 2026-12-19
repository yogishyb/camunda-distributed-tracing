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
    @Size(max = 128)
    private String messageName = "paymentReceived";

    @NotBlank
    @Size(max = 128)
    private String clientCode;

    @NotBlank
    @Size(max = 128)
    private String schemaId;

    @Schema(
            defaultValue = "LATEST",
            example = "LATEST"
    )
    private String workflowVersion;

    private MultipartFile payloadFile;
}
