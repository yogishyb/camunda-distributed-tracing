package com.yogish.camunda.flowgateway.inbound;

import com.yogish.camunda.flowgateway.inbound.RuntimeProfile.*;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

/** Resolves current persisted profile state; no connection profiles are read from Cloud Config. */
@Service
public class RuntimeProfileResolver {
    private final ProfileStore kafka;
    private final HttpProfiles http;

    public RuntimeProfileResolver(ProfileStore kafka, HttpProfiles http) {
        this.kafka = kafka;
        this.http = http;
    }

    /** Includes inactive profiles for history and inspection. */
    public RuntimeProfile find(Ref ref) {
        return switch (ref.transport()) {
            case KAFKA -> toRuntime(kafka.get(ref.id()));
            case HTTP -> toRuntime(http.get(ref.id()));
        };
    }

    public RuntimeProfile resolveKafka(long id) {
        return requireActive(find(new Ref(Transport.KAFKA, id)));
    }

    public RuntimeProfile resolveHttpDirect(String name) {
        var profile = resolveHttp(name);
        if (!(profile.action() instanceof DirectStart))
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Expected a direct start profile");
        return profile;
    }

    public RuntimeProfile resolveHttpMessage(String name) {
        var profile = resolveHttp(name);
        if (profile.action() instanceof DirectStart)
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Expected a message profile");
        return profile;
    }

    public RuntimeProfile resolveUpload(Ref ref) {
        var profile = find(ref);
        if (!(profile.action() instanceof DirectStart))
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Requires a direct workflow");
        return requireActive(profile);
    }

    /** Simulation is an explicit operator action and may use an inactive direct profile. */
    public RuntimeProfile resolveSimulation(Ref ref) {
        var profile = find(ref);
        if (!(profile.action() instanceof DirectStart))
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Requires a direct workflow");
        return profile;
    }

    private RuntimeProfile resolveHttp(String name) {
        var profile = toRuntime(http.resolve(name));
        if (!profile.active()) throw new ResponseStatusException(HttpStatus.NOT_FOUND, "No active HTTP profile");
        return profile;
    }

    private static RuntimeProfile requireActive(RuntimeProfile profile) {
        if (!profile.active()) throw new ResponseStatusException(HttpStatus.CONFLICT, "Profile inactive");
        return profile;
    }

    static RuntimeProfile toRuntime(Profile profile) {
        return new RuntimeProfile(profile.id(), profile.name(), profile.active(),
                new KafkaSource(profile.cluster(), profile.topic(), profile.groupId()),
                new MessageBinding(profile.message(), profile.messageVersion()),
                new DirectStart(profile.workflow(), profile.workflowVersion()));
    }

    static RuntimeProfile toRuntime(HttpProfiles.Route route) {
        Action action = switch (route.mode()) {
            case DIRECT -> new DirectStart(route.workflow(), route.workflowVersion());
            case MESSAGE_START -> new MessageStart();
            case CALLBACK -> new Callback();
        };
        return new RuntimeProfile(route.id(), route.name(), route.active(), new HttpSource(),
                new MessageBinding(route.message(), route.messageVersion()), action);
    }
}
