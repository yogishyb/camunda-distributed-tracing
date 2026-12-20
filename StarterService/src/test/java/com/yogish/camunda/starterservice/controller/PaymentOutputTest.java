package com.yogish.camunda.starterservice.controller;

import java.util.HashMap;
import java.util.Map;
import javax.xml.parsers.DocumentBuilderFactory;
import org.camunda.feel.api.FeelEngineBuilder;
import org.junit.jupiter.api.Test;
import org.w3c.dom.Element;

import static org.junit.jupiter.api.Assertions.*;

class PaymentOutputTest {
    private final org.camunda.feel.api.FeelEngineApi feel = FeelEngineBuilder.forJava().build();

    private Object evaluate(Element mapping, Map<String, Object> scope) {
        var result = feel.evaluateExpression(mapping.getAttribute("source").substring(1), scope);
        assertTrue(result.isSuccess(), result::toString);
        return result.result();
    }

    @Test
    void eachCompletionPreservesAllEarlierResults() throws Exception {
        var factory = DocumentBuilderFactory.newInstance();
        factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
        try (var xml = getClass().getResourceAsStream("/PAYMENT_INITIATION_PROCCESSOR_WORKFLOW.bpmn")) {
            var tasks = factory.newDocumentBuilder().parse(xml).getElementsByTagName("serviceTask");
            assertEquals(3, tasks.getLength());
            var aliases = new String[]{"validationResult", "transformationResult", "notification"};
            var results = new Object[]{Map.of("valid", true),
                    Map.of("transformedPayload", Map.of("notification", "Payment accepted")),
                    Map.of("status", "SIMULATED")};
            Map<String, Object> expected = new HashMap<>();
            Object processOutputs = Map.of();
            for (int i = 0; i < tasks.getLength(); i++) {
                Element task = (Element) tasks.item(i);
                Map<String, Object> scope = new HashMap<>();
                scope.put("workerOutputData", processOutputs);
                var inputs = task.getElementsByTagName("zeebe:input");
                for (int j = 0; j < inputs.getLength(); j++) {
                    Element mapping = (Element) inputs.item(j);
                    if (mapping.getAttribute("target").equals("previousWorkerOutputs")) {
                        scope.put("previousWorkerOutputs", evaluate(mapping, scope));
                    } else if (task.getAttribute("id").equals("Notify")) {
                        assertEquals(Map.of("payload", "Payment accepted"), evaluate(mapping, scope));
                    }
                }
                // The job completion shadows the process variable with a one-entry local map.
                scope.put("workerOutputData", Map.of(aliases[i], results[i]));
                Element output = (Element) task.getElementsByTagName("zeebe:output").item(0);
                // Combined output mapping mode builds a fresh document from the declared targets.
                String target = output.getAttribute("target");
                Object value = evaluate(output, scope);
                if (target.equals("workerOutputData")) {
                    processOutputs = value;
                } else {
                    assertEquals("workerOutputData." + aliases[i], target);
                    processOutputs = Map.of(aliases[i], value);
                }
                expected.put(aliases[i], results[i]);
                assertEquals(expected, processOutputs, task.getAttribute("id"));
            }
        }
    }
}
