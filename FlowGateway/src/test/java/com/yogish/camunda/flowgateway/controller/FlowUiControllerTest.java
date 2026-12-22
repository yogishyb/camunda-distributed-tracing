package com.yogish.camunda.flowgateway.controller;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

class FlowUiControllerTest {
    @Test
    void exposesConfiguredAdminLinkIndependentlyOfGatewayContext() throws Exception {
        String url = "https://tools.example.test/kafka/clusters/local";
        MockMvcBuilders.standaloneSetup(new FlowUiController(url)).build()
                .perform(get("/custom/ui/config").contextPath("/custom"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.application").value("gateway"))
                .andExpect(jsonPath("$.contextPath").value("/custom"))
                .andExpect(jsonPath("$.apiBasePath").value("/custom/api"))
                .andExpect(jsonPath("$.kafkaAdminUrl").value(url));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "  ", "bad url", "/relative", "javascript:alert(1)", "http://user:secret@localhost"})
    void omitsAbsentOrUnsafeLinks(String value) throws Exception {
        MockMvcBuilders.standaloneSetup(new FlowUiController(value)).build()
                .perform(get("/ui/config"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.kafkaAdminUrl").doesNotExist());
    }
}
