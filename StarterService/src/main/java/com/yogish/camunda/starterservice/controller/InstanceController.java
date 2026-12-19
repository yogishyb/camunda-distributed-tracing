package com.yogish.camunda.starterservice.controller;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectReader;
import com.yogish.camunda.starterservice.config.MessageRouting;
import com.yogish.camunda.starterservice.dto.CorrelationRequest;
import com.yogish.camunda.starterservice.dto.MessageRequest;
import com.yogish.camunda.starterservice.dto.StartInstanceDto;
import com.yogish.camunda.starterservice.dto.StartRequest;
import com.yogish.camunda.starterservice.dto.response.InstanceStartResponseDto;
import com.yogish.camunda.starterservice.dto.response.MessagePublishedResponse;
import com.yogish.camunda.starterservice.service.CorrelateMessageCommand;
import com.yogish.camunda.starterservice.service.InstanceService;
import com.yogish.camunda.starterservice.service.InvalidWorkflowVersionException;
import com.yogish.camunda.starterservice.service.StartInstanceCommand;
import jakarta.validation.Valid;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.ModelAttribute;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.multipart.MultipartFile;
import org.springframework.web.server.ResponseStatusException;

@RestController
public class InstanceController {
    private static final ObjectReader ATTRIBUTES = new ObjectMapper()
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .enable(com.fasterxml.jackson.core.JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
            .readerFor(new TypeReference<Map<String, JsonNode>>() {});
    private final InstanceService instanceService;

    private final MessageRouting routing;

    public InstanceController(InstanceService instanceService, MessageRouting routing) {
        this.routing = routing;
        this.instanceService = instanceService;
    }

    @PostMapping(path = "/start/file", consumes = MediaType.MULTIPART_FORM_DATA_VALUE,
            produces = MediaType.APPLICATION_JSON_VALUE)
    public InstanceStartResponseDto startFromFile(@Valid @ModelAttribute StartInstanceDto request)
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

        MessageRequest message = new MessageRequest(null, payload, parseAttributes(request.getAttributes()));
        return createInstance(new StartRequest(request.getWorkflowName(), request.getWorkflowVersion(), message));
    }

    private static Map<String, JsonNode> parseAttributes(String raw) {
        try {
            Map<String, JsonNode> attributes = ATTRIBUTES.readValue(raw);
            if (attributes != null && attributes.size() <= 64
                    && attributes.keySet().stream().noneMatch(String::isBlank)) {
                return attributes;
            }
        } catch (JsonProcessingException invalid) {
            // Do not expose the submitted metadata in an HTTP error.
        }
        throw new ResponseStatusException(HttpStatus.BAD_REQUEST,
                "attributes must be a JSON object with at most 64 distinct nonblank keys");
    }

    @PostMapping(path = "/start", consumes = MediaType.APPLICATION_JSON_VALUE)
    public InstanceStartResponseDto start(@Valid @RequestBody StartRequest request) {
        return createInstance(request);
    }

    private InstanceStartResponseDto createInstance(StartRequest request) {
        checkSize(request.incomingMessage());
        try {
            return instanceService.startInstance(new StartInstanceCommand(request.workflowName(),
                    request.workflowVersion(), request.incomingMessage().toMessage(routing.forWorkflow(request.workflowName()))));
        } catch (InvalidWorkflowVersionException invalidVersion) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, invalidVersion.getMessage());
        }
    }

    @PostMapping(path = "/messages/approval", consumes = MediaType.APPLICATION_JSON_VALUE)
    @ResponseStatus(HttpStatus.ACCEPTED)
    public MessagePublishedResponse publishApproval(@Valid @RequestBody CorrelationRequest request) {
        return instanceService.publishMessage(command(request, routing.approval()));
    }

    @PostMapping(path = "/messages/settlement", consumes = MediaType.APPLICATION_JSON_VALUE)
    @ResponseStatus(HttpStatus.ACCEPTED)
    public MessagePublishedResponse publishSettlement(@Valid @RequestBody CorrelationRequest request) {
        return instanceService.publishMessage(command(request, routing.settlement()));
    }

    @PostMapping(path = "/messages/start", consumes = MediaType.APPLICATION_JSON_VALUE)
    @ResponseStatus(HttpStatus.ACCEPTED)
    public MessagePublishedResponse publishStart(@Valid @RequestBody CorrelationRequest request) {
        return instanceService.publishStartMessage(command(request, routing.messageStart()));
    }

    private static CorrelateMessageCommand command(CorrelationRequest request, String messageName) {
        checkSize(request.incomingMessage());
        if (request.ttlSeconds() > Long.MAX_VALUE / 1000) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "TTL too large");
        }
        return new CorrelateMessageCommand(request.correlationKey(),
                Duration.ofSeconds(request.ttlSeconds()), request.incomingMessage().toMessage(messageName));
    }

    private static void checkSize(MessageRequest message) {
        if (message.payload().getBytes(StandardCharsets.UTF_8).length > 262_144) {
            throw new ResponseStatusException(HttpStatus.PAYLOAD_TOO_LARGE, "Payload exceeds 256 KiB");
        }
    }
}
