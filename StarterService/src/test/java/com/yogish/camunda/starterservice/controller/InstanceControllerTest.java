package com.yogish.camunda.starterservice.controller;

import com.yogish.camunda.starterservice.dto.response.InstanceStartResponseDto;
import com.yogish.camunda.starterservice.service.InstanceService;
import com.yogish.camunda.starterservice.service.InvalidWorkflowVersionException;
import com.yogish.camunda.starterservice.service.StartInstanceCommand;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockMultipartFile;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.multipart;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

class InstanceControllerTest {
    private final InstanceService service = mock(InstanceService.class);
    private MockMvc mvc;

    @BeforeEach
    void setup() {
        mvc = MockMvcBuilders.standaloneSetup(new InstanceController(service)).build();
    }

    @Test
    void forwardsMultipartRequestAsServiceCommand() throws Exception {
        String payload = "{\"name\":\"café\"}";
        StartInstanceCommand command = new StartInstanceCommand("PAYMENT_PROCESSOR", "LATEST", "CLIENT-A", "PAYMENT-V1", payload);
        when(service.startInstance(command)).thenReturn(new InstanceStartResponseDto("123", "PAYMENT_PROCESSOR", 1));
        mvc.perform(multipart("/start")
                .file(new MockMultipartFile("payloadFile", "payment.json", "application/json",
                        payload.getBytes(StandardCharsets.UTF_8)))
                .param("workflowName", "PAYMENT_PROCESSOR").param("workflowVersion", "LATEST")
                .param("clientCode", "CLIENT-A").param("schemaId", "PAYMENT-V1"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.instanceId").value("123"));
        verify(service).startInstance(command);
    }

    @Test
    void rejectsMissingSchemaId() throws Exception {
        mvc.perform(multipart("/start").file(new MockMultipartFile("payloadFile", "{}".getBytes(StandardCharsets.UTF_8)))
                .param("workflowName", "PAYMENT_PROCESSOR").param("clientCode", "CLIENT-A"))
                .andExpect(status().isBadRequest());
        verifyNoInteractions(service);
    }

    @Test
    void mapsInvalidVersionToBadRequest() throws Exception {
        when(service.startInstance(any())).thenThrow(new InvalidWorkflowVersionException());
        mvc.perform(multipart("/start").file(new MockMultipartFile("payloadFile", "{}".getBytes(StandardCharsets.UTF_8)))
                .param("workflowName", "PAYMENT_PROCESSOR").param("clientCode", "CLIENT-A")
                .param("schemaId", "PAYMENT-V1").param("workflowVersion", "0"))
                .andExpect(status().isBadRequest());
    }

    @Test
    void rejectsInvalidUtf8() throws Exception {
        mvc.perform(multipart("/start").file(new MockMultipartFile("payloadFile", new byte[]{(byte) 0xff}))
                .param("workflowName", "PAYMENT_PROCESSOR").param("clientCode", "CLIENT-A")
                .param("schemaId", "PAYMENT-V1"))
                .andExpect(status().isBadRequest());
        verifyNoInteractions(service);
    }

    @Test
    void rejectsOversizedFile() throws Exception {
        mvc.perform(multipart("/start").file(new MockMultipartFile("payloadFile", new byte[262_145]))
                .param("workflowName", "PAYMENT_PROCESSOR").param("clientCode", "CLIENT-A")
                .param("schemaId", "PAYMENT-V1"))
                .andExpect(status().isPayloadTooLarge());
        verifyNoInteractions(service);
    }
}
