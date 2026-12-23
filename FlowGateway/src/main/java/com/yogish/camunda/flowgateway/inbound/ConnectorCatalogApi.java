package com.yogish.camunda.flowgateway.inbound;

import java.util.List;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/** Discover supported connectors; existing typed create APIs remain authoritative. */
@RestController
@RequestMapping("/api/inbound/connectors")
class ConnectorCatalogApi {
    private final ConnectorCatalog catalog = new ConnectorCatalog();

    @GetMapping
    List<ConnectorCatalog.Provider> providers() {
        return catalog.providers();
    }

    @GetMapping("/{provider}/schema")
    ConnectorCatalog.Schema schema(@PathVariable String provider) {
        return catalog.schema(provider).orElseThrow(() ->
                new ResponseStatusException(HttpStatus.NOT_FOUND, "Unknown or unsupported connector"));
    }
}
