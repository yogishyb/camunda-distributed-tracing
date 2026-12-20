package com.yogish.camunda.flowgateway.error;

import io.grpc.Status;
import java.net.SocketTimeoutException;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import static org.junit.jupiter.api.Assertions.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

class GatewayErrorAdviceTest {
    @RestController
    static class TestApi {
        @GetMapping("/unavailable")
        void unavailable() {
            throw GatewayException.camunda(Status.UNAVAILABLE.withDescription("private upstream body").asRuntimeException());
        }

        @GetMapping("/timeout")
        void timeout() {
            throw GatewayException.camunda(new RuntimeException(new SocketTimeoutException("private payload")));
        }

        @GetMapping("/missing")
        void missing() {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Profile missing");
        }

        @GetMapping("/unexpected")
        void unexpected() { throw new RuntimeException("secret credentials"); }
    }

    private final org.springframework.test.web.servlet.MockMvc mvc =
            MockMvcBuilders.standaloneSetup(new TestApi()).setControllerAdvice(new GatewayErrorAdvice()).build();

    @Test
    void unavailableReturnsSafeStructuredRetryableError() throws Exception {
        var response = mvc.perform(get("/unavailable")).andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.code").value("CAMUNDA_UNAVAILABLE"))
                .andExpect(jsonPath("$.retryable").value(true))
                .andExpect(jsonPath("$.outcomeUnknown").value(true))
                .andExpect(jsonPath("$.detail").value("gRPC UNAVAILABLE")).andReturn().getResponse();
        assertFalse(response.getContentAsString().contains("private upstream body"));
    }

    @Test
    void timeoutAndUnexpectedFailuresHaveSafeResponses() throws Exception {
        mvc.perform(get("/timeout")).andExpect(status().isGatewayTimeout())
                .andExpect(jsonPath("$.code").value("CAMUNDA_TIMEOUT"));
        var response = mvc.perform(get("/unexpected")).andExpect(status().isInternalServerError())
                .andExpect(jsonPath("$.code").value("INTERNAL_ERROR")).andReturn().getResponse();
        assertFalse(response.getContentAsString().contains("secret credentials"));
    }

    @Test
    void existingResponseStatusesAndSafeReasonArePreserved() throws Exception {
        mvc.perform(get("/missing")).andExpect(status().isNotFound())
                .andExpect(jsonPath("$.message").value("Profile missing"))
                .andExpect(jsonPath("$.retryable").value(false));
    }
}
