package com.yogish.camunda.flowgateway.inbound;

import com.yogish.camunda.flowgateway.inbound.RuntimeProfile.Ref;
import com.yogish.camunda.flowgateway.inbound.RuntimeProfile.Transport;
import java.util.Map;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/api/inbound")
class ProfileUploadApi {
    private final RuntimeProfileResolver resolver;
    private final RuntimeDispatcher dispatcher;

    ProfileUploadApi(RuntimeProfileResolver resolver, RuntimeDispatcher dispatcher) {
        this.resolver = resolver;
        this.dispatcher = dispatcher;
    }

    @PostMapping(value = "/{kind:profiles|http}/{id}/upload", consumes = "multipart/form-data")
    Map<String,String> upload(@PathVariable String kind, @PathVariable long id,
                             @RequestParam("payload") org.springframework.web.multipart.MultipartFile file)
            throws java.io.IOException {
        return dispatch(kind, id, file, false);
    }

    @PostMapping(value = "/{kind:profiles|http}/{id}/simulate", consumes = "multipart/form-data")
    Map<String,String> simulate(@PathVariable String kind, @PathVariable long id,
                             @RequestParam("payload") org.springframework.web.multipart.MultipartFile file)
            throws java.io.IOException {
        return dispatch(kind, id, file, true);
    }

    private Map<String,String> dispatch(String kind, long id,
            org.springframework.web.multipart.MultipartFile file, boolean simulation) throws java.io.IOException {
        if (file.getSize() > InboundEnvelope.MAX_PAYLOAD_BYTES) throw new ResponseStatusException(HttpStatus.PAYLOAD_TOO_LARGE);
        if (id <= 0) throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Profile missing");
        var ref = new Ref(kind.equals("profiles") ? Transport.KAFKA : Transport.HTTP, id);
        var profile = simulation ? resolver.resolveSimulation(ref) : resolver.resolveUpload(ref);
        InboundEnvelope message;
        try {
            message = InboundEnvelope.upload(file.getBytes());
        } catch (IllegalArgumentException invalid) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Expected a nonempty UTF-8 payload");
        }
        var result = dispatcher.start(profile, message, simulation);
        return Map.of("instanceId", Long.toString(result.instanceKey()));
    }
}
