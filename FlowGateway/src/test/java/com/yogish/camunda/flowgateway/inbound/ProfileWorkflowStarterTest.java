package com.yogish.camunda.flowgateway.inbound;

import com.yogish.camunda.common.model.WorkflowContext;
import com.yogish.camunda.common.tracing.WorkflowTracing;
import com.yogish.camunda.flowgateway.workflow.adapter.camunda.CamundaWorkflowEngine;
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

class ProfileWorkflowStarterTest {
    private final CamundaClient client = mock(CamundaClient.class, RETURNS_DEEP_STUBS);
    private final ProfileInstances history = mock(ProfileInstances.class);
    private final WorkflowTracing tracing = new WorkflowTracing(OpenTelemetry.noop());
    private final ProfileWorkflowStarter starter =
            new ProfileWorkflowStarter(new CamundaWorkflowEngine(client, tracing, history), tracing);
    private final Profile profile = new Profile(7, "claims", "local", "claims", "group",
            "CLAIM", 2, "claim-process", null, true);

    @Test
    void profileUploadUsesSharedStartAndPreservesManualMessageContract() {
        var command = client.newCreateInstanceCommand().bpmnProcessId("claim-process").latestVersion();
        var event = mock(ProcessInstanceEvent.class);
        when(event.getProcessInstanceKey()).thenReturn(90071992547409931L);
        when(event.getBpmnProcessId()).thenReturn("claim-process");
        when(command.variables(any(ProfileWorkflowStarter.Start.class)).send().join()).thenReturn(event);
        clearInvocations(command);

        assertEquals("90071992547409931", starter.upload(profile,
                "{}".getBytes(StandardCharsets.UTF_8), "HTTP"));
        var captured = ArgumentCaptor.forClass(ProfileWorkflowStarter.Start.class);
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
        when(command.variables(any(ProfileWorkflowStarter.Start.class)).send().join())
                .thenReturn(mock(ProcessInstanceEvent.class));
        clearInvocations(command);

        byte[] key = {0, 1};
        byte[] value = "{}".getBytes(StandardCharsets.UTF_8);
        var record = new ConsumerRecord<>("claims", 1, 42L, key, value);
        byte[] binary = {(byte) 0xff};
        record.headers().add("binary", binary);
        new KafkaMessageAdapter(starter).start(profile, record);

        var captured = ArgumentCaptor.forClass(ProfileWorkflowStarter.Start.class);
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
        assertThrows(IllegalArgumentException.class, () -> starter.upload(profile, new byte[0], "HTTP"));
        assertThrows(IllegalArgumentException.class, () -> starter.upload(profile,
                new byte[]{(byte) 0xff}, "KAFKA"));
        assertThrows(IllegalArgumentException.class, () -> starter.upload(profile,
                new byte[InboundPayload.MAX_BYTES + 1], "HTTP"));
        verifyNoInteractions(client, history);
    }

    @Test
    void engineFailureDoesNotWriteStartHistory() {
        var command = client.newCreateInstanceCommand().bpmnProcessId("claim-process").latestVersion();
        when(command.variables(any(ProfileWorkflowStarter.Start.class)).send().join())
                .thenThrow(new IllegalStateException("Unavailable"));
        assertThrows(IllegalStateException.class, () -> starter.upload(profile,
                "{}".getBytes(StandardCharsets.UTF_8), "HTTP"));
        verifyNoInteractions(history);
    }
}
