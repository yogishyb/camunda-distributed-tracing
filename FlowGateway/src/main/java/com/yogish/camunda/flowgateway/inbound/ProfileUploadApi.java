package com.yogish.camunda.flowgateway.inbound;

import java.util.Map;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/api/inbound")
class ProfileUploadApi {
    private final ProfileStore store;
    private final HttpProfiles http;
    private final ProfileWorkflowStarter starter;

    ProfileUploadApi(ProfileStore store, HttpProfiles http, ProfileWorkflowStarter starter) {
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
