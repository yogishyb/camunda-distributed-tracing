package com.yogish.camunda.flowgateway.inbound;

import com.yogish.camunda.common.model.WorkflowContext;
import com.yogish.camunda.common.tracing.WorkflowTracing;
import com.yogish.camunda.flowgateway.workflow.adapter.camunda.CamundaWorkflowEngine;
import com.yogish.camunda.flowgateway.error.GatewayException;
import com.yogish.camunda.flowgateway.error.FailureCode;
import io.camunda.client.CamundaClient;
import io.camunda.client.api.response.ProcessInstanceEvent;
import io.opentelemetry.api.OpenTelemetry;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class RuntimeDispatcherTest {
    private final CamundaClient client = mock(CamundaClient.class, RETURNS_DEEP_STUBS);
    private final ProfileInstances history = mock(ProfileInstances.class);
    private final WorkflowTracing tracing = new WorkflowTracing(OpenTelemetry.noop());
    private final RuntimeDispatcher dispatcher =
            new RuntimeDispatcher(new CamundaWorkflowEngine(client, tracing, history), tracing);
    private final RuntimeProfile profile = new RuntimeProfile(7, "claims", true,
            new RuntimeProfile.KafkaSource("local", "claims", "group"),
            new RuntimeProfile.MessageBinding("CLAIM", 2), new RuntimeProfile.DirectStart("claim-process", null));
    private final RuntimeProfile httpProfile = new RuntimeProfile(7, "claims", true,
            new RuntimeProfile.HttpSource(), profile.message(), profile.action());

    @Test
    void profileUploadUsesSharedStartAndPreservesManualMessageContract() {
        var command = client.newCreateInstanceCommand().bpmnProcessId("claim-process").latestVersion();
        var event = mock(ProcessInstanceEvent.class);
        when(event.getProcessInstanceKey()).thenReturn(90071992547409931L);
        when(event.getBpmnProcessId()).thenReturn("claim-process");
        when(command.variables(any(BpmnInboundVariables.ProfileStart.class)).send().join()).thenReturn(event);
        clearInvocations(command);

        assertEquals(90071992547409931L, dispatcher.start(httpProfile,
                InboundEnvelope.upload("{}".getBytes(StandardCharsets.UTF_8)), false).instanceKey());
        var captured = ArgumentCaptor.forClass(BpmnInboundVariables.ProfileStart.class);
        verify(command).variables(captured.capture());
        var start = captured.getValue();
        var message = start.connectionProfileInboundMessage().get("CLAIM");
        assertNotNull(message.messageId());
        assertEquals("MANUAL", message.sourceType());
        assertEquals("{}", message.payload());
        assertEquals("claims", message.connectionProfileName());
        assertEquals(2, message.messageVersion());
        assertNull(message.sourceMetadata());
        var origin = new WorkflowContext.Origin("HTTP", 7, "claims");
        assertEquals(origin, start.workflowContext().inboundProfile());
        verify(history).record(origin, 90071992547409931L);
    }

    @Test
    void kafkaAdapterPreservesRecordIdentityAndBinaryMetadata() {
        var command = client.newCreateInstanceCommand().bpmnProcessId("claim-process").latestVersion();
        when(command.variables(any(BpmnInboundVariables.ProfileStart.class)).send().join())
                .thenReturn(mock(ProcessInstanceEvent.class));
        clearInvocations(command);

        byte[] key = {0, 1};
        byte[] value = "{}".getBytes(StandardCharsets.UTF_8);
        var record = new ConsumerRecord<>("claims", 1, 42L, key, value);
        byte[] binary = {(byte) 0xff};
        record.headers().add("binary", binary);
        new KafkaMessageAdapter(dispatcher).start(profile, record);

        var captured = ArgumentCaptor.forClass(BpmnInboundVariables.ProfileStart.class);
        verify(command).variables(captured.capture());
        var message = captured.getValue().connectionProfileInboundMessage().get("CLAIM");
        assertEquals("7:claims:1:42", message.messageId());
        assertEquals("KAFKA", message.sourceType());
        assertEquals("base64:" + Base64.getEncoder().encodeToString(binary), message.headers().get("binary"));
        assertEquals("local", message.sourceMetadata().cluster());
        assertEquals(42L, message.sourceMetadata().offset());
        assertEquals(1, message.sourceMetadata().partition());
        assertEquals(Base64.getEncoder().encodeToString(key), message.sourceMetadata().keyBase64());
    }

    @Test
    void rejectsInvalidUploadBeforeStartingAnyWorkflow() {
        assertThrows(IllegalArgumentException.class, () -> dispatcher.start(httpProfile, InboundEnvelope.upload(new byte[0]), false));
        assertThrows(IllegalArgumentException.class, () -> dispatcher.start(profile, InboundEnvelope.upload(new byte[]{(byte) 0xff}), false));
        assertThrows(IllegalArgumentException.class, () -> dispatcher.start(httpProfile, InboundEnvelope.upload(new byte[InboundEnvelope.MAX_PAYLOAD_BYTES + 1]), false));
        verifyNoInteractions(client, history);
    }

    @Test
    void engineFailureDoesNotWriteStartHistory() {
        var command = client.newCreateInstanceCommand().bpmnProcessId("claim-process").latestVersion();
        when(command.variables(any(BpmnInboundVariables.ProfileStart.class)).send().join())
                .thenThrow(new IllegalStateException("Unavailable"));
        assertEquals(FailureCode.CAMUNDA_OUTCOME_UNKNOWN,
                assertThrows(GatewayException.class, () -> dispatcher.start(httpProfile,
                        InboundEnvelope.upload("{}".getBytes(StandardCharsets.UTF_8)), false)).code());
        verifyNoInteractions(history);
    }

    @Test
    void httpDirectUsesSameDispatcherAndPreservesHttpContract() {
        var pinned = new RuntimeProfile(7, "claims", true, new RuntimeProfile.HttpSource(),
                profile.message(), new RuntimeProfile.DirectStart("claim-process", 4));
        var command = client.newCreateInstanceCommand().bpmnProcessId("claim-process").version(4);
        when(command.variables(any(com.yogish.camunda.common.model.MessageStartVariables.class)).send().join())
                .thenReturn(mock(ProcessInstanceEvent.class));
        clearInvocations(command);
        var envelope = InboundEnvelope.http("msg-1", "{}", java.util.Map.of("revision",
                com.fasterxml.jackson.databind.node.IntNode.valueOf(2)));
        dispatcher.start(pinned, envelope, false);
        var captured = ArgumentCaptor.forClass(com.yogish.camunda.common.model.MessageStartVariables.class);
        verify(command).variables(captured.capture());
        var projected = captured.getValue().connectionProfileInboundMessage().get("CLAIM");
        assertEquals("msg-1", projected.messageId());
        assertEquals("CLAIM", projected.messageName());
        assertEquals("application/json", projected.contentType());
        assertEquals(2, projected.attributes().get("revision").intValue());
        assertEquals(new WorkflowContext.Origin("HTTP", 7, "claims"), captured.getValue().workflowContext().inboundProfile());
    }

    @Test
    void dispatchRejectsInactiveOrMismatchedRoutesBeforeEngineCall() {
        var disabled = new RuntimeProfile(7, "claims", false, httpProfile.source(), profile.message(), profile.action());
        var message = InboundEnvelope.http("id", "{}", java.util.Map.of());
        assertThrows(IllegalArgumentException.class, () -> dispatcher.start(disabled, message, false));
        assertThrows(IllegalArgumentException.class, () -> dispatcher.start(profile, message, false));
        var kafkaMessage = new InboundEnvelope("id", InboundEnvelope.Source.KAFKA, "text/plain", "{}",
                java.util.Map.of(), java.util.Map.of(), new InboundEnvelope.KafkaMetadata("local", "wrong-topic", 0, 1, null),
                java.time.Instant.now());
        assertThrows(IllegalArgumentException.class, () -> dispatcher.start(profile, kafkaMessage, false));
        assertThrows(IllegalArgumentException.class, () -> dispatcher.publish(httpProfile, message, "c1", java.time.Duration.ZERO));
        var callback = new RuntimeProfile(7, "claims", true, httpProfile.source(), profile.message(), new RuntimeProfile.Callback());
        assertThrows(IllegalArgumentException.class, () -> dispatcher.start(callback, message, false));
        verifyNoInteractions(client, history);
    }
}
