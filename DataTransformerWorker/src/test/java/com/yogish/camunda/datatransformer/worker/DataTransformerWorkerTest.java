package com.yogish.camunda.datatransformer.worker;

import com.yogish.camunda.common.tracing.WorkflowTracing;
import com.yogish.camunda.common.worker.WorkerContext;
import io.camunda.client.CamundaClient;
import io.opentelemetry.api.OpenTelemetry;
import java.util.Map;
import com.fasterxml.jackson.databind.*;
import com.yogish.camunda.common.exception.NonRetryableJobException;
import java.util.HashMap;
import javax.xml.parsers.DocumentBuilderFactory;
import org.w3c.dom.Element;
import static org.junit.jupiter.api.Assertions.assertThrows;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;

class DataTransformerWorkerTest {
    private final ObjectMapper json = new ObjectMapper();
    private final DataTransformerWorker worker = new DataTransformerWorker(mock(CamundaClient.class),
            "example", new WorkflowTracing(OpenTelemetry.noop()));

    private JsonNode run(Object source, Map<String, String> headers) {
        return worker.doWork(new TransformationInput(json.valueToTree(source)),
                new WorkerContext(null, 1L, headers)).transformedPayload();
    }

    private JsonNode state(JsonNode payload) {
        var root = json.createObjectNode();
        root.putObject("MESSAGES_DATA").putObject("paymentReceived").set("payload", payload);
        return root;
    }

    private Map<String, String> headers(String model, String id) throws Exception {
        var doc = DocumentBuilderFactory.newInstance().newDocumentBuilder()
                .parse(getClass().getResourceAsStream("/" + model + ".bpmn"));
        var tasks = doc.getElementsByTagName("serviceTask");
        for (int i = 0; i < tasks.getLength(); i++) {
            var task = (Element) tasks.item(i);
            if (!id.equals(task.getAttribute("id"))) continue;
            var entries = task.getElementsByTagName("zeebe:header");
            var result = new HashMap<String, String>();
            for (int j = 0; j < entries.getLength(); j++) {
                var header = (Element) entries.item(j);
                result.put(header.getAttribute("key"), header.getAttribute("value"));
            }
            return result;
        }
        throw new AssertionError(id);
    }

    @Test
    void paymentWorkflowAcceptsSerializedAndStructuredMessages() throws Exception {
        var mapping = headers("data-processing", "Transform");
        JsonNode payload = json.readTree(getClass().getResourceAsStream("/start.json"))
                .at("/incomingMessage/payload");
        var expected = json.readTree(getClass().getResourceAsStream("/notification-target.json"));
        assertEquals(expected, run(state(payload), mapping));
        assertEquals(expected, run(state(json.readTree(payload.textValue())), mapping));
        assertThrows(NonRetryableJobException.class, () -> run(state(json.valueToTree("bad")), mapping));
    }

    @Test
    void parallelBranchesUseIndependentRootExpressions() throws Exception {
        var input = state(json.readTree(getClass().getResourceAsStream("/parallel.json"))
                .at("/incomingMessage/payload"));
        assertEquals("PAY-000001", run(input, headers("parallel-results", "A")).textValue());
        assertEquals("Example Recipient", run(input, headers("parallel-results", "B")).textValue());
    }

    @Test
    void requiresCompleteMapping() {
        var input = state(json.createObjectNode());
        var headers = new HashMap<String, String>();
        assertThrows(NonRetryableJobException.class, () -> run(input, headers));
        headers.put("mappingName", "test");
        headers.put("mappingVersion", "2");
        assertThrows(NonRetryableJobException.class, () -> run(input, headers));
        headers.put("mappingExpression", "{");
        assertThrows(NonRetryableJobException.class, () -> run(input, headers));
        headers.put("mappingExpression", ".missing");
        assertThrows(NonRetryableJobException.class, () -> run(input, headers));
    }
}
