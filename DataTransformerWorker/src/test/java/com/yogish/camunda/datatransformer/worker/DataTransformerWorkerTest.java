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

    @Test
    void legacyText() {
        assertEquals("HELLO", run(" hello ", Map.of()).textValue());
    }

    @Test
    void paymentWorkflowAcceptsSerializedAndStructuredMessages() throws Exception {
        var doc = DocumentBuilderFactory.newInstance().newDocumentBuilder()
                .parse(getClass().getResourceAsStream("/data-processing.bpmn"));
        var nodes = doc.getElementsByTagName("zeebe:header");
        var headers = new HashMap<String, String>();
        for (int i = 0; i < nodes.getLength(); i++) {
            Element e = (Element) nodes.item(i);
            headers.put(e.getAttribute("key"), e.getAttribute("value"));
        }
        JsonNode payload = json.readTree(getClass().getResourceAsStream("/start.json"))
                .at("/incomingMessage/payload");
        var expected = json.readTree(getClass().getResourceAsStream("/notification-target.json"));
        assertEquals(expected, run(payload, headers));
        assertEquals(expected, run(json.readTree(payload.textValue()), headers));
    }

    @Test
    void rejectsPartialConfigurationAndMalformedData() {
        var headers = new HashMap<>(Map.of("mappingName", "test", "mappingVersion", "2"));
        assertThrows(NonRetryableJobException.class, () -> run("{}", headers));
        headers.put("mappingExpression", ".");
        assertThrows(NonRetryableJobException.class, () -> run("bad", headers));
        headers.put("mappingExpression", "{");
        assertThrows(NonRetryableJobException.class, () -> run("{}", headers));
        headers.put("mappingExpression", ".missing");
        assertThrows(NonRetryableJobException.class, () -> run("{}", headers));
    }
}
