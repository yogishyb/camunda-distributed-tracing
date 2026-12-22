package com.yogish.camunda.flowgateway.controller;

import jakarta.servlet.http.HttpServletRequest;
import java.util.Map;
import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.ResponseBody;

@Controller
public class FlowUiController {
    @GetMapping("/ui/")
    public String index() { return "forward:/ui/index.html"; }

    @GetMapping("/ui/config")
    @ResponseBody
    public Map<String, String> config(HttpServletRequest request) {
        String context = request.getContextPath();
        return Map.of("application", "gateway", "contextPath", context, "apiBasePath", context + "/api");
    }
}
