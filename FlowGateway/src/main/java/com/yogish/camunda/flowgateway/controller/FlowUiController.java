package com.yogish.camunda.flowgateway.controller;

import jakarta.servlet.http.HttpServletRequest;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.LinkedHashMap;
import java.util.Map;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.ResponseBody;

@Controller
public class FlowUiController {
    private final String kafkaAdminUrl;

    public FlowUiController(@Value("${flow.gateway.ui.kafka-admin-url:}") String kafkaAdminUrl) {
        this.kafkaAdminUrl = publicLink(kafkaAdminUrl.strip());
    }

    // Only expose browser links without embedded credentials. This shortcut is optional.
    private static String publicLink(String value) {
        try {
            URI uri = new URI(value);
            if (uri.getHost() != null && uri.getUserInfo() == null &&
                    ("http".equalsIgnoreCase(uri.getScheme()) || "https".equalsIgnoreCase(uri.getScheme()))) {
                return value;
            }
        } catch (URISyntaxException ignored) {
            // Invalid configuration should not prevent the gateway from serving traffic.
        }
        return null;
    }

    @GetMapping("/ui/")
    public String index() { return "forward:/ui/index.html"; }

    @GetMapping("/ui/config")
    @ResponseBody
    public Map<String, String> config(HttpServletRequest request) {
        String context = request.getContextPath();
        Map<String, String> config = new LinkedHashMap<>();
        config.put("application", "gateway");
        config.put("contextPath", context);
        config.put("apiBasePath", context + "/api");
        if (kafkaAdminUrl != null) config.put("kafkaAdminUrl", kafkaAdminUrl);
        return config;
    }
}
