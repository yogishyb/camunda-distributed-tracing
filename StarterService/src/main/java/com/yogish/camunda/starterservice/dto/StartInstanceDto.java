package com.yogish.camunda.starterservice.dto;


import com.fasterxml.jackson.annotation.JsonProperty;
import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotBlank;
import lombok.Data;
import org.springframework.web.multipart.MultipartFile;

@Data
public class StartInstanceDto {

    @NotBlank
    private String workflowName;

    @Schema(
            defaultValue = "LATEST",
            example = "LATEST"
    )
    private String workflowVersion;

    @JsonProperty(access = JsonProperty.Access.WRITE_ONLY)
    private MultipartFile payloadFile;

    @JsonProperty(access = JsonProperty.Access.READ_ONLY)
    private String instanceId;

//    public void setWorkflowVersion(String workflowVersion) {
//
//        if (workflowVersion == null || workflowVersion.isBlank() || workflowVersion.equals("string")) {
//            this.workflowVersion = "LATEST";
//            return;
//        }
//        this.workflowVersion = workflowVersion;
//    }
}
