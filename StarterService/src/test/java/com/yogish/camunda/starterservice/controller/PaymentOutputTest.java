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

    private Object evaluate(Element mapping, Map<String,Object> scope) {
        var result=feel.evaluateExpression(mapping.getAttribute("source").substring(1),scope);
        assertTrue(result.isSuccess(),result::toString);
        return result.result();
    }

    @Test
    void eachCompletionPreservesAllEarlierResults() throws Exception {
        var factory=DocumentBuilderFactory.newInstance();
        factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl",true);
        try(var xml=getClass().getResourceAsStream("/PAYMENT_INITIATION_PROCCESSOR_WORKFLOW.bpmn")) {
            var document=factory.newDocumentBuilder().parse(xml);
            var tasks=document.getElementsByTagName("serviceTask");
            assertEquals(4,tasks.getLength());
            Map<String,Element> byId=new HashMap<>();
            for(int i=0;i<tasks.getLength();i++) {
                var task=(Element)tasks.item(i);byId.put(task.getAttribute("id"),task);
            }
            // The production default is the HTML transformer; the JSON branch is disabled.
            var flows=document.getElementsByTagName("sequenceFlow");
            boolean jsonDisabled=false;
            for(int i=0;i<flows.getLength();i++) {
                Element flow=(Element)flows.item(i);
                if(flow.getAttribute("targetRef").equals("Transform"))
                    jsonDisabled=flow.getElementsByTagName("conditionExpression").item(0)!=null
                            && flow.getElementsByTagName("conditionExpression").item(0).getTextContent().equals("=false");
            }
            assertTrue(jsonDisabled);
            var sequence=new String[]{"Validate","Activity_1gr53it","Notify"};
            var aliases=new String[]{"validationResult","transformationResult","notification"};
            var targets=new String[]{"validationResult","transformationResult","notificationResult"};
            Object[] results={Map.of("valid",true),Map.of("transformedPayload",Map.of("htmlBody","<p>Payment accepted</p>")),
                    Map.of("status","SIMULATED")};
            Map<String,Object> persisted=new HashMap<>();
            String payload="{\"paymentId\":\"PAY-1\",\"metadata\":{\"clientMail\":\"recipient@example.test\"}}";
            for(int i=0;i<sequence.length;i++) {
                var task=byId.get(sequence[i]);
                assertNotNull(task);
                Map<String,Object> scope=new HashMap<>();
                scope.put("workerOutputData",Map.copyOf(persisted));
                scope.put("MESSAGES_DATA",Map.of("PAYMENT_INITIATION_REQUEST_MSG",Map.of("payload",payload)));
                if(sequence[i].equals("Notify")) {
                    Element input=(Element)task.getElementsByTagName("zeebe:input").item(0);
                    assertEquals(Map.of("body","<p>Payment accepted</p>","to","recipient@example.test",
                            "subject","PAY-1 Payment init request received successfully"),evaluate(input,scope));
                }
                // The worker sends only its own result under the task-local root.
                scope.put("workerResult",Map.of(aliases[i],results[i]));
                Element output=(Element)task.getElementsByTagName("zeebe:output").item(0);
                assertEquals("workerOutputData."+targets[i],output.getAttribute("target"));
                Object value=evaluate(output,scope);
                assertEquals(results[i],value);
                persisted.put(targets[i],value);
                for(int j=0;j<=i;j++) assertEquals(results[j],persisted.get(targets[j]));
            }
            assertEquals(3,persisted.size());
        }
    }
}
