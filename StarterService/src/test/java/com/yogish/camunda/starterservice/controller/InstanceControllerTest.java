package com.yogish.camunda.starterservice.controller;

import com.yogish.camunda.starterservice.dto.response.InstanceStartResponseDto;
import com.yogish.camunda.starterservice.dto.response.MessagePublishedResponse;
import com.yogish.camunda.starterservice.service.InstanceService;
import com.yogish.camunda.starterservice.service.InvalidWorkflowVersionException;
import com.yogish.camunda.starterservice.service.StartInstanceCommand;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.mock.web.MockMultipartFile;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.multipart;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

class InstanceControllerTest {
    private final InstanceService service = mock(InstanceService.class);
    private MockMvc mvc;

    @BeforeEach
    void setup() {
        mvc = MockMvcBuilders.standaloneSetup(new InstanceController(service, TestRouting.ROUTES)).build();
    }

    @Test
    void forwardsMultipartRequestAsServiceCommand() throws Exception {
        String payload = "{\"name\":\"café\"}";
        when(service.startInstance(any())).thenReturn(new InstanceStartResponseDto("123", "PAYMENT_PROCESSOR", 1));
        mvc.perform(multipart("/start/file")
                .file(new MockMultipartFile("payloadFile", "payment.json", "application/json",
                        payload.getBytes(StandardCharsets.UTF_8)))
                .param("workflowName", "PAYMENT_PROCESSOR").param("workflowVersion", "LATEST")
                .param("clientCode", "CLIENT-A").param("schemaId", "PAYMENT-V1"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.instanceId").value("123"));
        ArgumentCaptor<StartInstanceCommand> captured = ArgumentCaptor.captor();
        verify(service).startInstance(captured.capture());
        StartInstanceCommand command = captured.getValue();
        assertEquals(payload, command.incomingMessage().payload());
        assertEquals("PAYMENT-V1", command.incomingMessage().attributes().get("schemaId").asText());
        assertEquals("CLIENT-A", command.incomingMessage().attributes().get("clientCode").asText());
    }

    @Test
    void acceptsGenericInputsWithoutPaymentFields() throws Exception {
        mvc.perform(post("/start").contentType("application/json").content("""
                {"workflowName":"insurance","incomingMessage":{
                 "payload":"{}","attributes":{"tenantId":"ACME","revision":2}}}
                """)).andExpect(status().isOk());
        verify(service).startInstance(argThat(command ->
                command.incomingMessage().messageName().equals("startMessage") &&
                command.incomingMessage().attributes().get("revision").intValue() == 2));
    }

    @Test
    void acceptsMessagesWithoutPromisingCorrelation() throws Exception {
        when(service.publishMessage(any())).thenReturn(new MessagePublishedResponse("m", "25"));
        mvc.perform(post("/messages/approval").contentType("application/json").content("""
                {"correlationKey":"p1","incomingMessage":{"messageId":"m","payload":"{}"}}
                """)).andExpect(status().isAccepted()).andExpect(jsonPath("$.messageKey").value("25"));
        verify(service).publishMessage(argThat(command -> command.timeToLive().isZero()
                && command.incomingMessage().messageName().equals("paymentApproved")));
    }

    @Test
    void selectsServerRoutesForStartAndSettlement() throws Exception {
        String body = """
                {"correlationKey":"p1","incomingMessage":{"payload":"{}"}}
                """;
        mvc.perform(post("/messages/start").contentType("application/json").content(body))
                .andExpect(status().isAccepted());
        mvc.perform(post("/messages/settlement").contentType("application/json").content(body))
                .andExpect(status().isAccepted());
        verify(service).publishStartMessage(argThat(command ->
                command.incomingMessage().messageName().equals("paymentReceived")));
        verify(service).publishMessage(argThat(command ->
                command.incomingMessage().messageName().equals("paymentSettled")));
    }

    @Test
    void rejectsInvalidCorrelation() throws Exception {
        mvc.perform(post("/messages/approval").contentType("application/json").content("""
                {"correlationKey":"","ttlSeconds":-5,"incomingMessage":{"payload":"{}"}}
                """)).andExpect(status().isBadRequest());
        verifyNoInteractions(service);
    }

    @Test
    void rejectsRequestsSentToTheWrongStartRoute() throws Exception {
        mvc.perform(multipart("/start").file(new MockMultipartFile("payloadFile", new byte[]{1})))
                .andExpect(status().isUnsupportedMediaType());
        mvc.perform(post("/start/file").contentType("application/json").content("{}"))
                .andExpect(status().isUnsupportedMediaType());
        verifyNoInteractions(service);
    }

    @Test
    void rejectsMissingSchemaId() throws Exception {
        mvc.perform(multipart("/start/file").file(new MockMultipartFile("payloadFile", "{}".getBytes(StandardCharsets.UTF_8)))
                .param("workflowName", "PAYMENT_PROCESSOR").param("clientCode", "CLIENT-A"))
                .andExpect(status().isBadRequest());
        verifyNoInteractions(service);
    }

    @Test
    void mapsInvalidVersionToBadRequest() throws Exception {
        when(service.startInstance(any())).thenThrow(new InvalidWorkflowVersionException());
        mvc.perform(multipart("/start/file").file(new MockMultipartFile("payloadFile", "{}".getBytes(StandardCharsets.UTF_8)))
                .param("workflowName", "PAYMENT_PROCESSOR").param("clientCode", "CLIENT-A")
                .param("schemaId", "PAYMENT-V1").param("workflowVersion", "0"))
                .andExpect(status().isBadRequest());
    }

    @Test
    void rejectsInvalidUtf8() throws Exception {
        mvc.perform(multipart("/start/file").file(new MockMultipartFile("payloadFile", new byte[]{(byte) 0xff}))
                .param("workflowName", "PAYMENT_PROCESSOR").param("clientCode", "CLIENT-A")
                .param("schemaId", "PAYMENT-V1"))
                .andExpect(status().isBadRequest());
        verifyNoInteractions(service);
    }

    @Test
    void rejectsOversizedFile() throws Exception {
        mvc.perform(multipart("/start/file").file(new MockMultipartFile("payloadFile", new byte[262_145]))
                .param("workflowName", "PAYMENT_PROCESSOR").param("clientCode", "CLIENT-A")
                .param("schemaId", "PAYMENT-V1"))
                .andExpect(status().isPayloadTooLarge());
        verifyNoInteractions(service);
    }
}
