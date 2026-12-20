package com.yogish.camunda.starterservice.inbound;

import java.util.Map;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

@ConfigurationProperties("inbound")
record Clusters(Map<String, String> clusters) {
    String address(String name) {
        String address = clusters.get(name);
        if (address == null) throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Unknown cluster");
        return address;
    }
}

@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(Clusters.class)
class InboundConfiguration {}
