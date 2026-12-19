package com.yogish.camunda.starterservice.controller;

import com.yogish.camunda.starterservice.dto.StartInstanceDto;
import com.yogish.camunda.starterservice.dto.response.InstanceStartResponseDto;
import com.yogish.camunda.starterservice.service.InstanceService;
import com.yogish.camunda.starterservice.service.InvalidWorkflowVersionException;
import com.yogish.camunda.starterservice.service.StartInstanceCommand;
import jakarta.validation.Valid;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.ModelAttribute;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.multipart.MultipartFile;
import org.springframework.web.server.ResponseStatusException;

@RestController
public class InstanceController {
    private final InstanceService instanceService;

    public InstanceController(InstanceService instanceService) {
        this.instanceService = instanceService;
    }

    @PostMapping(path = "/start", consumes = MediaType.MULTIPART_FORM_DATA_VALUE,
            produces = MediaType.APPLICATION_JSON_VALUE)
    public InstanceStartResponseDto startInstance(@Valid @ModelAttribute StartInstanceDto request)
            throws IOException {
        MultipartFile file = request.getPayloadFile();
        if (file == null || file.isEmpty()) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "payloadFile is required");
        }
        if (file.getSize() > 262_144) {
            throw new ResponseStatusException(HttpStatus.PAYLOAD_TOO_LARGE, "Payload exceeds 256 KiB");
        }
        String payload;
        try {
            payload = StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(file.getBytes())).toString();
        } catch (CharacterCodingException invalidUtf8) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Expected UTF-8 JSON");
        }

        try {
            return instanceService.startInstance(new StartInstanceCommand(request.getWorkflowName(),
                    request.getWorkflowVersion(), request.getClientCode(), request.getSchemaId(), payload));
        } catch (InvalidWorkflowVersionException invalidVersion) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, invalidVersion.getMessage());
        }
    }
}
