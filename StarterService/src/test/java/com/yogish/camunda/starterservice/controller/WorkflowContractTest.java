package com.yogish.camunda.starterservice.controller;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.yogish.camunda.common.model.*;
import com.yogish.camunda.common.worker.WorkerOutputResolver;
import com.yogish.camunda.starterservice.dto.CorrelationRequest;
import com.yogish.camunda.starterservice.dto.StartRequest;
import io.camunda.client.impl.CamundaObjectMapper;
import java.io.IOException;
import java.io.InputStream;
import java.util.HashSet;
import java.util.Set;
import javax.xml.parsers.DocumentBuilderFactory;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.NodeList;

import static org.junit.jupiter.api.Assertions.*;

class WorkflowContractTest {
    private final ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule());
    private final CamundaObjectMapper zeebe = new CamundaObjectMapper(mapper);

    private <T> T fixture(String name, Class<T> type) throws IOException {
        try (InputStream input = getClass().getResourceAsStream("/" + name + ".json")) {
            assertNotNull(input);
            return mapper.readValue(input, type);
        }
    }

    @org.junit.jupiter.api.Test
    void workflowStateUsesTheCanonicalMessageRoot() throws Exception {
        var state = new WorkflowVariables(new WorkflowContext(null), java.util.Map.of(),
                java.util.Map.of(), java.util.Map.of());
        String encoded = zeebe.toJson(state);
        var root = mapper.readTree(encoded);
        assertEquals(4, root.size());
        assertTrue(root.required("MESSAGES_DATA").isObject());
        assertEquals(state, zeebe.fromJson(encoded, WorkflowVariables.class));
    }

    @ParameterizedTest
    @ValueSource(strings = {"start", "parallel", "claim", "unknown-schema"})
    void directStartsSendOnlyIngestionAndContext(String fixture) throws Exception {
        StartRequest request = fixture(fixture, StartRequest.class);
        InboundMessage message = request.incomingMessage().toMessage(null);
        var variables = new MessageStartVariables(message, new WorkflowContext(
                new TraceContext("00-0123456789abcdef0123456789abcdef-0123456789abcdef-01", null)));
        String encoded = zeebe.toJson(variables);
        assertEquals(variables, zeebe.fromJson(encoded, MessageStartVariables.class));
        JsonNode root = mapper.readTree(encoded);
        assertEquals(2, root.size());
        assertFalse(root.required("connectionProfileInboundMessage").required(MessageStartVariables.MANUAL_KEY).has("messageName"));
        assertEquals(message.payload(), root.required("connectionProfileInboundMessage").required(MessageStartVariables.MANUAL_KEY).required("payload").textValue());
        assertTrue(root.required("workflowContext").has("traceContext"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"message-start", "approval", "settlement", "wrong-key"})
    void onlyMessageStartCarriesContext(String fixture) throws Exception {
        CorrelationRequest request = fixture(fixture, CorrelationRequest.class);
        String name = switch (fixture) {
            case "message-start" -> "paymentReceived";
            case "settlement" -> "paymentSettled";
            default -> "paymentApproved";
        };
        InboundMessage message = request.incomingMessage().toMessage(name);
        boolean start = fixture.equals("message-start");
        Object envelope = start ? new MessageStartVariables(message, new WorkflowContext(null))
                : new MessageVariables(message);
        JsonNode root = mapper.readTree(zeebe.toJson(envelope));
        assertEquals(start, root.has("workflowContext"));
        assertEquals(start ? 2 : 1, root.size());
        assertEquals(message.messageId(), root.required("connectionProfileInboundMessage").required(name).required("messageId").textValue());
    }

    @ParameterizedTest
    @ValueSource(strings = {"data-processing", "parallel-results", "claim-validation", "payment-events", "PAYMENT_PROCESSOR"})
    void startEventOwnsWorkflowInitialization(String model) throws Exception {
        var factory = DocumentBuilderFactory.newInstance();
        factory.setNamespaceAware(true);
        factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
        try (var stream = getClass().getResourceAsStream("/" + model + ".bpmn")) {
            assertNotNull(stream);
            var starts = factory.newDocumentBuilder().parse(stream)
                    .getElementsByTagNameNS("http://www.omg.org/spec/BPMN/20100524/MODEL", "startEvent");
            assertEquals(1, starts.getLength());
            var outputs = ((Element) starts.item(0)).getElementsByTagNameNS(
                    "http://camunda.org/schema/zeebe/1.0", "output");
            String slot = model.equals("claim-validation") ? "CLAIM_RECEIVED_MESSAGE" : "paymentReceived";
            var expected = new java.util.HashMap<String, String>();
            String source = model.equals("payment-events") ? "=connectionProfileInboundMessage"
                    : "=if get value(connectionProfileInboundMessage, \"@manual\") != null then { " + slot
                    + ": get value(connectionProfileInboundMessage, \"@manual\") } else connectionProfileInboundMessage";
            if (model.equals("payment-events")) expected.put("startHttpProfileId", "=workflowContext.inboundProfile.id");
            expected.put("MESSAGES_DATA", source);
            expected.put("workflowContext", "=workflowContext");
            if (model.equals("claim-validation")) {
                assertEquals("CLAIM_VALIDATION_WF", ((Element) starts.item(0).getParentNode()).getAttribute("id"));
            } else {
                expected.put("decisions", "={}");
                expected.put("workerOutputData", "={}");
            }
            var actual = new java.util.HashMap<String, String>();
            for (int i = 0; i < outputs.getLength(); i++) {
                var output = (Element) outputs.item(i);
                assertNull(actual.put(output.getAttribute("target"), output.getAttribute("source")));
            }
            assertEquals(expected, actual);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"data-processing", "claim-validation", "payment-events", "parallel-results", "PAYMENT_INITIATION_PROCCESSOR_WORKFLOW"})
    void mappingsMatchOutputResolverAndIsolateMessageSlots(String model) throws Exception {
        DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();
        factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
        try (InputStream stream = getClass().getResourceAsStream("/" + model + ".bpmn")) {
            Document document = factory.newDocumentBuilder().parse(stream);
            Set<String> targets = new HashSet<>();
            NodeList tasks = document.getElementsByTagName("serviceTask");
            assertTrue(tasks.getLength() > 0);
            for (int index = 0; index < tasks.getLength(); index++) {
                Element task = (Element) tasks.item(index);
                String type = ((Element) task.getElementsByTagName("zeebe:taskDefinition").item(0)).getAttribute("type");
                String alias = null;
                NodeList headers = task.getElementsByTagName("zeebe:header");
                for (int h = 0; h < headers.getLength(); h++) {
                    Element header = (Element) headers.item(h);
                    if ("workerOutputKeyName".equals(header.getAttribute("key"))) {
                        alias = header.getAttribute("value");
                    }
                }
                String name = WorkerOutputResolver.resolve(alias, type, task.getAttribute("id"));
                Element output = (Element) task.getElementsByTagName("zeebe:output").item(0);
                NodeList inputs = task.getElementsByTagName("zeebe:input");
                boolean payment = model.equals("PAYMENT_INITIATION_PROCCESSOR_WORKFLOW");
                assertEquals("=workerResult." + name, output.getAttribute("source"));
                String expectedTarget="workerOutputData." + (payment && name.equals("notification")?"notificationResult":name);
                assertEquals(expectedTarget,output.getAttribute("target"));
                if (!targets.add(expectedTarget)) {
                    // Payment's two alternative transformers share a destination intentionally.
                    assertTrue(payment && name.equals("transformationResult"));
                    assertTrue(Set.of("Transform","Activity_1gr53it").contains(task.getAttribute("id")));
                    assertExclusiveAlternativeTransformers(document);
                }
                int configCount = inputs.getLength();
                if (type.equals("data-transformer")) {
                    assertEquals(0, configCount);
                } else {
                    assertEquals(1, configCount);
                    Element mapping = (Element) inputs.item(0);
                    assertEquals("workerConfig", mapping.getAttribute("target"));
                    if (type.equals("data-validator")) {
                        assertTrue(java.util.stream.IntStream.range(0, headers.getLength())
                                .mapToObj(i -> (Element) headers.item(i))
                                .anyMatch(h -> "dmnTableName".equals(h.getAttribute("key"))
                                        && !h.getAttribute("value").isBlank()));
                        String source = mapping.getAttribute("source");
                        String message = switch (model) {
                            case "claim-validation" -> "CLAIM_RECEIVED_MESSAGE";
                            case "PAYMENT_INITIATION_PROCCESSOR_WORKFLOW" -> "PAYMENT_INITIATION_REQUEST_MSG";
                            default -> "paymentReceived";
                        };
                        assertTrue(source.contains("payloadToValidate: MESSAGES_DATA." + message + ".payload,"));
                        assertTrue(source.contains("dmnLookupParameters:"));
                        if (model.equals("claim-validation")) {
                            assertTrue(source.contains("from json(payloadToValidate)"));
                            assertTrue(source.contains("tenantId: claim.tenantId, revision: claim.revision"));
                            assertFalse(source.contains(".attributes"));
                        }
                    }
                }
            }
            if (model.equals("payment-events")) {
                NodeList events = document.getElementsByTagName("intermediateCatchEvent");
                assertEquals(2, events.getLength());
                for (int i = 0; i < events.getLength(); i++) {
                    Element event = (Element) events.item(i);
                    NodeList outputs = event.getElementsByTagName("zeebe:output");
                    assertEquals(1, outputs.getLength());
                    Element mapping = (Element) outputs.item(0);
                    assertEquals("=context merge([MESSAGES_DATA, connectionProfileInboundMessage])", mapping.getAttribute("source"));
                    assertEquals("MESSAGES_DATA", mapping.getAttribute("target"));
                }
            }
        }
    }
    private static void assertExclusiveAlternativeTransformers(Document document) {
        var flows=document.getElementsByTagName("sequenceFlow");
        var incoming=new java.util.HashMap<String,String>();
        var outgoing=new java.util.HashMap<String,String>();
        for(int i=0;i<flows.getLength();i++) {
            Element flow=(Element)flows.item(i);
            String source=flow.getAttribute("sourceRef"), target=flow.getAttribute("targetRef");
            if(Set.of("Transform","Activity_1gr53it").contains(target)) incoming.put(target,source);
            if(Set.of("Transform","Activity_1gr53it").contains(source)) outgoing.put(source,target);
        }
        assertEquals(2,incoming.size());
        assertEquals(2,outgoing.size());
        assertEquals(1,new HashSet<>(incoming.values()).size());
        assertEquals(1,new HashSet<>(outgoing.values()).size());
        var gateways=document.getElementsByTagName("exclusiveGateway");
        Set<String> ids=new HashSet<>();
        for(int i=0;i<gateways.getLength();i++) ids.add(((Element)gateways.item(i)).getAttribute("id"));
        assertTrue(ids.containsAll(incoming.values()));
        assertTrue(ids.containsAll(outgoing.values()));
    }

}
