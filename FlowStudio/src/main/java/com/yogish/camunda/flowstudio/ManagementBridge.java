package com.yogish.camunda.flowstudio;

import com.fasterxml.jackson.databind.JsonNode;
import java.net.URI;
import java.time.Duration;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.*;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientResponseException;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.server.ResponseStatusException;

/** Explicit same-origin routes for the local design workspace. No arbitrary proxy destination. */
@RestController
@RequestMapping("/api/management")
@ConditionalOnProperty(name="flow.studio.management.enabled",havingValue="true")
class ManagementBridge {
    private final RestClient manager;
    ManagementBridge(@Value("${flow.studio.management.base-url}") String baseUrl,
                     @Value("${server.address:}") String bindAddress) {
        if (!"127.0.0.1".equals(bindAddress) && !"::1".equals(bindAddress))
            throw new IllegalArgumentException("Unauthenticated Studio management bridge requires server.address=127.0.0.1 or ::1");
        var factory=new SimpleClientHttpRequestFactory();
        factory.setConnectTimeout(Duration.ofSeconds(3));
        factory.setReadTimeout(Duration.ofSeconds(10));
        URI uri=URI.create(baseUrl);
        if(!("http".equals(uri.getScheme()) || "https".equals(uri.getScheme())) || uri.getHost()==null
                || uri.getUserInfo()!=null || uri.getQuery()!=null || uri.getFragment()!=null)
            throw new IllegalArgumentException("Invalid Flow Manager URL");
        manager=RestClient.builder().baseUrl(baseUrl.replaceAll("/+$","")).requestFactory(factory).build();
    }
    @GetMapping("/artifacts")
    ResponseEntity<byte[]> artifacts(@RequestParam(defaultValue="0") int offset) {
        return get("/api/design/artifacts?offset="+offset);
    }
    @GetMapping("/artifacts/{id}/revisions/{revision}")
    ResponseEntity<byte[]> revision(@PathVariable UUID id,@PathVariable int revision) {
        return get("/api/design/artifacts/"+id+"/revisions/"+revision);
    }
    @PostMapping("/artifacts")
    ResponseEntity<byte[]> create(@RequestBody JsonNode body) { return post("/api/design/artifacts",body); }
    @PostMapping("/artifacts/{id}/revisions")
    ResponseEntity<byte[]> append(@PathVariable UUID id,@RequestBody JsonNode body) {
        return post("/api/design/artifacts/"+id+"/revisions",body);
    }
    @GetMapping("/releases")
    ResponseEntity<byte[]> releases(@RequestParam(defaultValue="0") int offset) {
        return get("/api/deployments?offset="+offset);
    }
    @PostMapping("/releases")
    ResponseEntity<byte[]> submit(@RequestBody JsonNode body) { return post("/api/deployments",body); }
    @PostMapping("/releases/{id}/review")
    ResponseEntity<byte[]> review(@PathVariable UUID id,@RequestBody JsonNode body) {
        return post("/api/deployments/"+id+"/review",body);
    }
    private ResponseEntity<byte[]> get(String route) { return exchange(manager.get().uri(route)); }
    private ResponseEntity<byte[]> post(String route,JsonNode body) {
        return exchange(manager.post().uri(route).contentType(MediaType.APPLICATION_JSON).body(body));
    }
    private ResponseEntity<byte[]> exchange(RestClient.RequestHeadersSpec<?> request) {
        try {
            var response=request.accept(MediaType.APPLICATION_JSON).retrieve().toEntity(byte[].class);
            return ResponseEntity.status(response.getStatusCode()).contentType(MediaType.APPLICATION_JSON).body(response.getBody());
        } catch(RestClientResponseException failure) {
            return ResponseEntity.status(failure.getStatusCode()).contentType(MediaType.APPLICATION_JSON).body(failure.getResponseBodyAsByteArray());
        } catch(ResourceAccessException unavailable) {
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE,"Flow Manager unavailable");
        }
    }
}
