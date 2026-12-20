package com.yogish.camunda.starterservice.inbound;

import jakarta.validation.Valid;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.ExecutionException;
import org.apache.kafka.clients.admin.Admin;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/api/inbound")
class InboundApi {
    private final ProfileStore store;
    private final InboundListeners listeners;
    private final Clusters clusters;

    private final HttpProfiles http;

    InboundApi(ProfileStore store, InboundListeners listeners, Clusters clusters, HttpProfiles http) {
        this.http = http;
        this.store = store;
        this.listeners = listeners;
        this.clusters = clusters;
    }

    @GetMapping("/http")
    List<HttpProfiles.Route> httpProfiles() { return http.routes(null); }

    @PostMapping("/http")
    @ResponseStatus(HttpStatus.CREATED)
    void addHttp(@Valid @RequestBody HttpProfiles.Create profile) { http.add(profile); }

    @PutMapping("/http/{id}/active")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    void activateHttp(@PathVariable long id, @RequestBody boolean active) { http.activate(id, active); }

    @GetMapping("/clusters")
    Map<String,String> clusters() { return clusters.clusters(); }

    record Choices(List<String> topics, List<String> groups) {}

    @GetMapping("/metadata")
    Choices metadata(@RequestParam String cluster) throws InterruptedException {
        var admin = Admin.create(Map.of("bootstrap.servers", clusters.address(cluster),
                "request.timeout.ms", 4000, "default.api.timeout.ms", 6000));
        try {
            var topics = admin.listTopics().names();
            var groups = admin.listConsumerGroups().all();
            var names = topics.get().stream().sorted().toList();
            try {
                return new Choices(names, groups.get().stream().map(g -> g.groupId()).sorted().toList());
            } catch (ExecutionException unavailable) {
                return new Choices(names, List.of());
            }
        } catch (ExecutionException unavailable) {
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Kafka discovery unavailable");
        } finally {
            admin.close(Duration.ofMillis(500));
        }
    }

    @GetMapping("/messages")
    List<?> definitions() { return store.definitions(); }

    @PostMapping("/messages")
    @ResponseStatus(HttpStatus.CREATED)
    void addDefinition(@Valid @RequestBody Definition definition) {
        if (definition.sample().isNull() || definition.sample().toString().length() > 262144)
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Expected a non-null sample up to 256K characters");
        store.add(definition);
    }

    record Status(Profile profile, String status) {}

    @GetMapping("/profiles")
    List<Status> profiles() {
        return store.profiles(null).stream().map(p -> new Status(p, listeners.status(p))).toList();
    }

    @PostMapping("/profiles")
    @ResponseStatus(HttpStatus.CREATED)
    void addProfile(@Valid @RequestBody NewProfile p) throws InterruptedException {
        if (!metadata(p.cluster()).topics().contains(p.topic()))
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Select an existing Kafka topic");
        store.add(p);
    }

    @PutMapping("/profiles/{id}/active")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    void activate(@PathVariable long id, @RequestBody boolean active) {
        listeners.setActive(id, active);
    }

    @ExceptionHandler(DataIntegrityViolationException.class)
    @ResponseStatus(HttpStatus.CONFLICT)
    Map<String,String> conflict() {
        return Map.of("message", "Check the message definition, unique name and topic/group combination.");
    }
}

@RestController
@RequestMapping("/api/inbound")
class ProfileUploadApi {
    private final ProfileStore store;
    private final HttpProfiles http;
    private final KafkaWorkflowStarter starter;

    ProfileUploadApi(ProfileStore store, HttpProfiles http, KafkaWorkflowStarter starter) {
        this.store = store;
        this.http = http;
        this.starter = starter;
    }

    @PostMapping(value = "/{kind:profiles|http}/{id}/upload", consumes = "multipart/form-data")
    Map<String,String> upload(@PathVariable String kind, @PathVariable long id,
                             @RequestParam("payload") org.springframework.web.multipart.MultipartFile file)
            throws java.io.IOException {
        if (file.getSize() > 262144) throw new ResponseStatusException(HttpStatus.PAYLOAD_TOO_LARGE);
        boolean kafka = kind.equals("profiles");
        Profile profile;
        if (kafka) {
            profile = store.get(id);
        } else {
            var route = http.routes(null).stream().filter(r -> r.id() == id).findFirst()
                    .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND));
            if (route.mode() != HttpProfiles.Mode.DIRECT)
                throw new ResponseStatusException(HttpStatus.CONFLICT, "Requires a direct workflow");
            profile = new Profile(id, route.name(), null, null, null, route.message(),
                    route.messageVersion(), route.workflow(), route.workflowVersion(), route.active());
        }
        if (!profile.active()) throw new ResponseStatusException(HttpStatus.CONFLICT, "Profile inactive");
        try {
            return Map.of("instanceId", starter.upload(profile, file.getBytes(), kafka ? "KAFKA" : "HTTP"));
        } catch (IllegalArgumentException invalid) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Expected a nonempty UTF-8 payload");
        }
    }
}
