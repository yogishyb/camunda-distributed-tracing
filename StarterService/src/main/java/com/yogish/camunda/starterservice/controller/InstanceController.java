package com.yogish.camunda.starterservice.controller;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectReader;
import com.yogish.camunda.starterservice.inbound.HttpProfiles;
import com.yogish.camunda.common.model.WorkflowContext.Origin;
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
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestParam;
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

    private final HttpProfiles profiles;

    public InstanceController(InstanceService instanceService, HttpProfiles profiles) {
        this.profiles = profiles;
        this.instanceService = instanceService;
    }

    @PostMapping(path = "/start/file", consumes = MediaType.MULTIPART_FORM_DATA_VALUE,
            produces = MediaType.APPLICATION_JSON_VALUE)
    public InstanceStartResponseDto startFromFile(@Valid @ModelAttribute StartInstanceDto request)
            throws IOException {
        MessageRequest message = fileMessage(request.getPayloadFile(), request.getAttributes());
        return createInstance(new StartRequest(request.getWorkflowName(), request.getWorkflowVersion(), message));
    }

    private static MessageRequest fileMessage(MultipartFile file, String attributes) throws IOException {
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

        return new MessageRequest(null, payload, parseAttributes(attributes));
    }

    private static Map<String, JsonNode> parseAttributes(String raw) {
        if (raw.length() > 65536)
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Attributes too large");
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
                    request.workflowVersion(), request.incomingMessage().toMessage(null)));
        } catch (InvalidWorkflowVersionException invalidVersion) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, invalidVersion.getMessage());
        }
    }

    @PostMapping(path = "/ingestion/{profile}", consumes = MediaType.APPLICATION_JSON_VALUE)
    public InstanceStartResponseDto ingest(@PathVariable String profile, @RequestBody String payload) {
        return startProfile(profile, new MessageRequest(null, payload, Map.of()));
    }

    @PostMapping(path = "/ingestion/{profile}", consumes = MediaType.MULTIPART_FORM_DATA_VALUE)
    public InstanceStartResponseDto ingestFile(@PathVariable String profile,
            @RequestParam MultipartFile payloadFile, @RequestParam(defaultValue = "{}") String attributes)
            throws IOException {
        return startProfile(profile, fileMessage(payloadFile, attributes));
    }

    private InstanceStartResponseDto startProfile(String profile, MessageRequest message) {
        var route = profiles.resolve(profile);
        if (route.mode() != HttpProfiles.Mode.DIRECT)
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Expected a direct start profile");
        checkSize(message);
        return instanceService.startInstance(new StartInstanceCommand(route.workflow(),
                route.workflowVersion() == null ? "LATEST" : route.workflowVersion().toString(),
                message.toMessage(route.message()), new Origin("HTTP", route.id(), route.name())));
    }

    @PostMapping(path = "/messages/{profile}", consumes = MediaType.APPLICATION_JSON_VALUE)
    @ResponseStatus(HttpStatus.ACCEPTED)
    public MessagePublishedResponse publish(@PathVariable String profile,
                                              @Valid @RequestBody CorrelationRequest request) {
        var route = profiles.resolve(profile);
        return switch (route.mode()) {
            case MESSAGE_START -> instanceService.publishStartMessage(command(request, route));
            case CALLBACK -> instanceService.publishMessage(command(request, route));
            case DIRECT -> throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Expected a message profile");
        };
    }

    private static CorrelateMessageCommand command(CorrelationRequest request, HttpProfiles.Route route) {
        checkSize(request.incomingMessage());
        if (request.ttlSeconds() > Long.MAX_VALUE / 1000) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "TTL too large");
        }
        return new CorrelateMessageCommand(request.correlationKey(),
                Duration.ofSeconds(request.ttlSeconds()), request.incomingMessage().toMessage(route.message()),
                new Origin("HTTP", route.id(), route.name()));
    }

    private static void checkSize(MessageRequest message) {
        if (message.payload().getBytes(StandardCharsets.UTF_8).length > 262_144) {
            throw new ResponseStatusException(HttpStatus.PAYLOAD_TOO_LARGE, "Payload exceeds 256 KiB");
        }
    }
}
