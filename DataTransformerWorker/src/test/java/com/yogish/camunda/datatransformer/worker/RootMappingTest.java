package com.yogish.camunda.datatransformer.worker;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.yogish.camunda.common.tracing.WorkflowTracing;
import com.yogish.camunda.common.worker.JobVariables;
import com.yogish.camunda.common.worker.WorkerResult;
import io.camunda.client.CamundaClient;
import io.camunda.client.api.response.ActivatedJob;
import io.camunda.client.api.worker.JobClient;
import io.opentelemetry.api.OpenTelemetry;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import javax.xml.parsers.DocumentBuilderFactory;
import org.junit.jupiter.api.Test;
import org.w3c.dom.Element;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.*;

class RootMappingTest {
    private final ObjectMapper json = new ObjectMapper();
    private final JobClient commands = mock(JobClient.class, RETURNS_DEEP_STUBS);
    private final ActivatedJob job = mock(ActivatedJob.class);
    private final DataTransformerWorker worker = new DataTransformerWorker(mock(CamundaClient.class),
            "data-transformer", new WorkflowTracing(OpenTelemetry.noop()));

    private String fixture(String file) throws Exception {
        try (var stream = getClass().getResourceAsStream("/" + file)) {
            return new String(stream.readAllBytes(), StandardCharsets.UTF_8).strip();
        }
    }

    private Map<String, String> headers(String expression) {
        return Map.of("workerOutputName", "transformation",
                "mappingName", "enrichment", "mappingVersion", "1", "mappingExpression", expression);
    }

    private void execute(JsonNode state, Map<String, String> headers) throws Exception {
        when(job.getVariables()).thenReturn(state.toString());
        when(job.getVariablesAsType(JobVariables.class)).thenReturn(json.treeToValue(state, JobVariables.class));
        when(job.getCustomHeaders()).thenReturn(headers);
        worker.handle(commands, job);
    }

    private void completed(JsonNode target) {
        var result = new WorkerResult<>(Map.of("transformation", new TransformationOutput(target)));
        verify(commands.newCompleteCommand(0L).variables(result)).send();
        verify(commands, never()).newFailCommand(anyLong());
    }

    @Test
    void joinsBothPayloadRepresentationsWithoutWorkerConfig() throws Exception {
        execute(json.readTree(fixture("enrichment-input.json")), headers(fixture("enrichment.jslt")));
        completed(json.readTree(fixture("enrichment-output.json")));
    }

    @Test
    void exposesOnlyWorkflowNamespaces() throws Exception {
        var root = (ObjectNode) json.readTree(fixture("enrichment-input.json"));
        ((ObjectNode) root.required("MESSAGES_DATA")).putObject("KAFKA_MESSAGE").put("payload", "test");
        var expected = root.deepCopy();
        root.put("secret", "unrelated").putObject("workerConfig").put("payload", "ignored");
        execute(root, headers("."));
        completed(expected);
    }

    @Test
    void missingCallbackFailsWithoutRetryOrPartialOutput() throws Exception {
        var root = json.readTree(fixture("enrichment-input.json"));
        ((ObjectNode) root.get("MESSAGES_DATA")).remove("validationResponse");
        execute(root, headers(fixture("enrichment.jslt")));
        verify(commands.newFailCommand(0L).retries(0).errorMessage("JSLT failed for enrichment v1")).send();
        verify(commands, never()).newCompleteCommand(anyLong());
    }

    @Test
    void runsActualCatchEventMapping() throws Exception {
        var doc = DocumentBuilderFactory.newInstance().newDocumentBuilder()
                .parse(getClass().getResourceAsStream("/BPMN/payment-events.bpmn"));
        var tasks = doc.getElementsByTagName("serviceTask");
        var headers = new HashMap<String, String>();
        for (int i = 0; i < tasks.getLength(); i++) {
            var task = (Element) tasks.item(i);
            if (!task.getAttribute("id").equals("Transform")) continue;
            var entries = task.getElementsByTagName("zeebe:header");
            for (int j = 0; j < entries.getLength(); j++) {
                var entry = (Element) entries.item(j);
                headers.put(entry.getAttribute("key"), entry.getAttribute("value"));
            }
        }
        assertEquals(fixture("settlement.jslt"), headers.get("mappingExpression"));
        var state = json.createObjectNode();
        var messages = state.putObject("MESSAGES_DATA");
        Map<String, String> slots = Map.of("message-start", "paymentReceived",
                "approval", "paymentApproved", "settlement", "paymentSettled");
        for (String name : slots.keySet()) {
            JsonNode message = json.readTree(fixture(name + ".json")).required("incomingMessage");
            messages.set(slots.get(name), message);
        }
        state.putObject("workerOutputData").putObject("validation").put("valid", true);
        execute(state, headers);
        completed(json.readTree("""
                {"transactionId":"PAY-000001","amount":1250.75,"approval":"APPROVED",
                 "settlement":"SETTLED","validated":true,"notification":"Payment PAY-000001 is SETTLED"}
                """));
    }
}
