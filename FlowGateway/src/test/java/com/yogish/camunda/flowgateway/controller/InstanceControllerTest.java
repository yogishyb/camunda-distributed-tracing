package com.yogish.camunda.flowgateway.controller;

import com.yogish.camunda.flowgateway.dto.response.InstanceStartResponseDto;
import com.yogish.camunda.flowgateway.service.InstanceService;
import com.yogish.camunda.flowgateway.service.InvalidWorkflowVersionException;
import com.yogish.camunda.flowgateway.service.StartInstanceCommand;
import java.nio.charset.StandardCharsets;
import com.yogish.camunda.flowgateway.inbound.RuntimeProfile;
import com.yogish.camunda.flowgateway.inbound.RuntimeProfile.*;
import com.yogish.camunda.flowgateway.inbound.RuntimeProfileResolver;
import com.yogish.camunda.flowgateway.inbound.RuntimeDispatcher;
import com.yogish.camunda.flowgateway.workflow.WorkflowEngine;
import com.yogish.camunda.common.tracing.WorkflowTracing;
import io.opentelemetry.api.OpenTelemetry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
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
    private final WorkflowEngine engine = mock(WorkflowEngine.class);
    private MockMvc mvc;

    @BeforeEach
    void setup() {
        RuntimeProfileResolver profiles = mock(RuntimeProfileResolver.class);
        when(profiles.resolveHttpMessage("start")).thenReturn(new RuntimeProfile(1, "start", true,
                new HttpSource(), new MessageBinding("paymentReceived", 1), new MessageStart()));
        when(profiles.resolveHttpMessage("approval")).thenReturn(new RuntimeProfile(2, "approval", true,
                new HttpSource(), new MessageBinding("paymentApproved", 1), new Callback()));
        when(profiles.resolveHttpMessage("settlement")).thenReturn(new RuntimeProfile(3, "settlement", true,
                new HttpSource(), new MessageBinding("paymentSettled", 1), new Callback()));
        mvc = MockMvcBuilders.standaloneSetup(new InstanceController(service, profiles,
                new RuntimeDispatcher(engine, new WorkflowTracing(OpenTelemetry.noop())))).build();
        when(engine.publishCallback(any())).thenAnswer(call ->
                new WorkflowEngine.MessageReceipt(call.<com.yogish.camunda.flowgateway.service.CorrelateMessageCommand>getArgument(0).incomingMessage().messageId(), 25L));
        when(engine.publishStartMessage(any())).thenReturn(new WorkflowEngine.MessageReceipt("started", 26L));
    }

    @Test
    void forwardsMultipartRequestAsServiceCommand() throws Exception {
        String payload = "{\"name\":\"café\"}";
        when(service.startInstance(any())).thenReturn(new InstanceStartResponseDto("123", "PAYMENT_PROCESSOR", 1));
        mvc.perform(multipart("/start/file")
                .file(new MockMultipartFile("payloadFile", "payment.json", "application/json",
                        payload.getBytes(StandardCharsets.UTF_8)))
                .param("workflowName", "PAYMENT_PROCESSOR").param("workflowVersion", "LATEST")
                .param("attributes", "{\"clientCode\":\"CLIENT-A\",\"schemaId\":\"PAYMENT-V1\"}"))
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
                command.incomingMessage().messageName() == null &&
                command.incomingMessage().attributes().get("revision").intValue() == 2));
    }

    @Test
    void acceptsMessagesWithoutPromisingCorrelation() throws Exception {
        mvc.perform(post("/messages/approval").contentType("application/json").content("""
                {"correlationKey":"p1","incomingMessage":{"messageId":"m","payload":"{}"}}
                """)).andExpect(status().isAccepted()).andExpect(jsonPath("$.messageKey").value("25"));
        verify(engine).publishCallback(argThat(command -> command.timeToLive().isZero()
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
        verify(engine).publishStartMessage(argThat(command ->
                command.incomingMessage().messageName().equals("paymentReceived")));
        verify(engine).publishCallback(argThat(command ->
                command.incomingMessage().messageName().equals("paymentSettled")));
    }

    @Test
    void rejectsInvalidCorrelation() throws Exception {
        mvc.perform(post("/messages/approval").contentType("application/json").content("""
                {"correlationKey":"","ttlSeconds":-5,"incomingMessage":{"payload":"{}"}}
                """)).andExpect(status().isBadRequest());
        verifyNoInteractions(service, engine);
    }

    @Test
    void rejectsRequestsSentToTheWrongStartRoute() throws Exception {
        mvc.perform(multipart("/start").file(new MockMultipartFile("payloadFile", new byte[]{1})))
                .andExpect(status().isUnsupportedMediaType());
        mvc.perform(post("/start/file").contentType("application/json").content("{}"))
                .andExpect(status().isUnsupportedMediaType());
        verifyNoInteractions(service, engine);
    }

    @Test
    void forwardsClaimFileAndTypedAttributesSeparately() throws Exception {
        String payload = "{\"claimId\":\"C001\"}";
        mvc.perform(multipart("/start/file")
                .file(new MockMultipartFile("payloadFile", "claim.json", "application/json",
                        payload.getBytes(StandardCharsets.UTF_8)))
                .param("workflowName", "CLAIM_VALIDATION_WF")
                .param("attributes", "{\"tenantId\":\"ACME\",\"revision\":2,\"flag\":true}"))
                .andExpect(status().isOk());
        var captured = ArgumentCaptor.forClass(StartInstanceCommand.class);
        verify(service).startInstance(captured.capture());
        var message = captured.getValue().incomingMessage();
        assertEquals(payload, message.payload());
        assertNull(message.messageName());
        assertEquals("ACME", message.attributes().get("tenantId").textValue());
        assertTrue(message.attributes().get("revision").isIntegralNumber());
        assertEquals(2, message.attributes().get("revision").intValue());
        assertTrue(message.attributes().get("flag").booleanValue());
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "bad", "[]", "null", "1", "{} {}",
            "{\" \":1}", "{\"x\":1,\"x\":2}"})
    void rejectsInvalidAttributes(String raw) throws Exception {
        mvc.perform(multipart("/start/file").file("payloadFile", new byte[]{1})
                .param("workflowName", "CLAIM_VALIDATION_WF").param("attributes", raw))
                .andExpect(status().isBadRequest());
        verifyNoInteractions(service, engine);
    }

    @Test
    void acceptsEmptyMetadataAndRejectsMoreThan64Keys() throws Exception {
        mvc.perform(multipart("/start/file").file("payloadFile", "{}".getBytes(StandardCharsets.UTF_8))
                .param("workflowName", "generic").param("attributes", "{}"))
                .andExpect(status().isOk());
        verify(service).startInstance(argThat(c -> c.incomingMessage().attributes().isEmpty()));
        String tooMany = java.util.stream.IntStream.range(0, 65)
                .mapToObj(i -> "\"" + i + "\":1")
                .collect(java.util.stream.Collectors.joining(",", "{", "}"));
        mvc.perform(multipart("/start/file").file("payloadFile", "{}".getBytes(StandardCharsets.UTF_8))
                .param("workflowName", "generic").param("attributes", tooMany))
                .andExpect(status().isBadRequest());
        verifyNoMoreInteractions(service);
    }

    @Test
    void rejectsMissingAttributes() throws Exception {
        mvc.perform(multipart("/start/file").file(new MockMultipartFile("payloadFile", "{}".getBytes(StandardCharsets.UTF_8)))
                .param("workflowName", "PAYMENT_PROCESSOR").param("clientCode", "CLIENT-A"))
                .andExpect(status().isBadRequest());
        verifyNoInteractions(service, engine);
    }

    @Test
    void mapsInvalidVersionToBadRequest() throws Exception {
        when(service.startInstance(any())).thenThrow(new InvalidWorkflowVersionException());
        mvc.perform(multipart("/start/file").file(new MockMultipartFile("payloadFile", "{}".getBytes(StandardCharsets.UTF_8)))
                .param("workflowName", "PAYMENT_PROCESSOR").param("attributes", "{\"clientCode\":\"CLIENT-A\",\"schemaId\":\"PAYMENT-V1\"}").param("workflowVersion", "0"))
                .andExpect(status().isBadRequest());
    }

    @Test
    void rejectsInvalidUtf8() throws Exception {
        mvc.perform(multipart("/start/file").file(new MockMultipartFile("payloadFile", new byte[]{(byte) 0xff}))
                .param("workflowName", "PAYMENT_PROCESSOR").param("attributes", "{\"clientCode\":\"CLIENT-A\",\"schemaId\":\"PAYMENT-V1\"}"))
                .andExpect(status().isBadRequest());
        verifyNoInteractions(service, engine);
    }

    @Test
    void rejectsOversizedFile() throws Exception {
        mvc.perform(multipart("/start/file").file(new MockMultipartFile("payloadFile", new byte[262_145]))
                .param("workflowName", "PAYMENT_PROCESSOR").param("attributes", "{\"clientCode\":\"CLIENT-A\",\"schemaId\":\"PAYMENT-V1\"}"))
                .andExpect(status().isPayloadTooLarge());
        verifyNoInteractions(service, engine);
    }
}
