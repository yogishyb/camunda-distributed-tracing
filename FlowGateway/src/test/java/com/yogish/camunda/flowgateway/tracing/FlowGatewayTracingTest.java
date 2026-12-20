package com.yogish.camunda.flowgateway.tracing;

import com.yogish.camunda.common.model.MessageStartVariables;
import com.yogish.camunda.common.tracing.WorkflowTracing;
import com.yogish.camunda.flowgateway.controller.InstanceController;
import com.yogish.camunda.flowgateway.inbound.RuntimeProfileResolver;
import com.yogish.camunda.flowgateway.inbound.RuntimeDispatcher;
import com.yogish.camunda.flowgateway.inbound.ProfileInstances;
import com.yogish.camunda.flowgateway.service.impl.CamundaInstanceService;
import com.yogish.camunda.flowgateway.workflow.adapter.camunda.CamundaWorkflowEngine;
import io.camunda.client.CamundaClient;
import io.camunda.client.api.command.CreateProcessInstanceCommandStep1.CreateProcessInstanceCommandStep3;
import io.camunda.client.api.response.ProcessInstanceEvent;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.context.Context;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.mock.web.MockMultipartFile;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.multipart;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

class FlowGatewayTracingTest {
    @Test
    void returnsTraceIdAndInjectsWorkflowStartSpanIntoZeebeVariables() throws Exception {
        InMemorySpanExporter exporter = InMemorySpanExporter.create();
        try (SdkTracerProvider provider = SdkTracerProvider.builder()
                     .addSpanProcessor(SimpleSpanProcessor.create(exporter)).build()) {
            WorkflowTracing tracing = new WorkflowTracing(OpenTelemetrySdk.builder()
                    .setTracerProvider(provider).build());
            CamundaClient client = mock(CamundaClient.class, RETURNS_DEEP_STUBS);
            CreateProcessInstanceCommandStep3 selected = client.newCreateInstanceCommand()
                    .bpmnProcessId("data-processing").latestVersion();
            ProcessInstanceEvent instance = mock(ProcessInstanceEvent.class);
            when(instance.getProcessInstanceKey()).thenReturn(123L);
            when(instance.getBpmnProcessId()).thenReturn("data-processing");
            when(instance.getVersion()).thenReturn(1);
            when(selected.variables(any(MessageStartVariables.class)).send().join()).thenReturn(instance);
            clearInvocations(selected);

            MockMvc mvc = MockMvcBuilders.standaloneSetup(
                    new InstanceController(new CamundaInstanceService(new CamundaWorkflowEngine(client, tracing, mock(ProfileInstances.class))), mock(RuntimeProfileResolver.class), mock(RuntimeDispatcher.class)))
                    .addFilters(new WorkflowTraceFilter(tracing)).build();
            MvcResult result = mvc.perform(multipart("/start/file")
                    .file(new MockMultipartFile("payloadFile", "{}".getBytes(StandardCharsets.UTF_8)))
                    .param("workflowName", "data-processing")
                    .param("attributes", "{\"clientCode\":\"CLIENT-A\",\"schemaId\":\"PAYMENT-V1\"}")
                    .header("traceparent", "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01"))
                    .andExpect(status().isOk()).andExpect(jsonPath("$.instanceId").value("123"))
                    .andExpect(header().string("X-Trace-Id", "0123456789abcdef0123456789abcdef"))
                    .andReturn();

            ArgumentCaptor<MessageStartVariables> captor = ArgumentCaptor.captor();
            verify(selected).variables(captor.capture());
            MessageStartVariables variables = captor.getValue();
            Context remote = tracing.extractWorkflowContext(variables.workflowContext());
            SpanData workflow = exporter.getFinishedSpanItems().stream()
                    .filter(span -> span.getName().equals("camunda.workflow.start")).findFirst().orElseThrow();
            SpanData http = exporter.getFinishedSpanItems().stream()
                    .filter(span -> span.getName().equals("POST /start/file")).findFirst().orElseThrow();
            assertEquals(result.getResponse().getHeader("X-Trace-Id"), workflow.getTraceId());
            assertEquals(http.getSpanId(), workflow.getParentSpanId());
            assertEquals(workflow.getSpanId(), Span.fromContext(remote).getSpanContext().getSpanId());
            assertEquals("{}", variables.connectionProfileInboundMessage().get(MessageStartVariables.MANUAL_KEY).payload());
        }
    }
}
