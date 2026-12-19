package com.yogish.camunda.starterservice.controller;

import com.yogish.camunda.starterservice.dto.StartInstanceDto;
import com.yogish.camunda.starterservice.dto.response.InstanceStartResponseDto;
import io.camunda.client.CamundaClient;
import jakarta.validation.Valid;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Map;

import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.ModelAttribute;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@Slf4j
@RestController
public class InstanceController {
    private final CamundaClient client;

    public InstanceController(CamundaClient client) {
        this.client = client;
    }

    @PostMapping(path = "/start", consumes = MediaType.MULTIPART_FORM_DATA_VALUE,
            produces = MediaType.APPLICATION_JSON_VALUE)
    public InstanceStartResponseDto startInstance(@Valid @ModelAttribute StartInstanceDto request)
            throws IOException {
        var file = request.getPayloadFile();
        if (file == null || file.isEmpty()) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "payloadFile is required");
        }
        String payload = new String(file.getBytes(), StandardCharsets.UTF_8);
        String version = request.getWorkflowVersion();
        var command = client.newCreateInstanceCommand().bpmnProcessId(request.getWorkflowName().strip());
        var selected = version == null || version.isBlank() || "LATEST".equalsIgnoreCase(version.strip())
                ? command.latestVersion() : command.version(parseVersion(version));
        var instance = selected.variables(Map.of("payload", payload)).send().join();
        return new InstanceStartResponseDto(Long.toString(instance.getProcessInstanceKey()),
                instance.getBpmnProcessId(), instance.getVersion());
    }

    private static int parseVersion(String value) {
        try {
            int version = Integer.parseInt(value.strip());
            if (version > 0) {
                return version;
            }
        } catch (NumberFormatException ignored) {
            // Report malformed and out-of-range versions as the same client error.
        }
        throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Expected LATEST or a positive version");
    }
}
