package com.yogish.camunda.starterservice.inbound;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import com.yogish.camunda.common.model.WorkflowContext.Origin;
import io.camunda.client.CamundaClient;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class InstanceHistoryTest {
    private final ObjectMapper json = new ObjectMapper();
    private final Origin origin = new Origin("KAFKA", 1, "claims");
    private final String key = "9007199254740993";
    private final String trace = "4bf92f3577b34da6a3ce929d0e0e4736";

    @Test
    void checksProfileIdentityAndCanRecoverOlderKafkaStarts() throws Exception {
        var legacy = json.readTree("""
                {"CLAIM":{"sourceType":"KAFKA","connectionProfileName":"claims","messageId":"1:topic:0:9"}}
                """);
        assertTrue(InstanceHistory.belongsTo(origin, json.createObjectNode(), legacy));
        var context = json.readTree("""
                {"inboundProfile":{"transport":"HTTP","id":1,"name":"claims"}}
                """);
        assertFalse(InstanceHistory.belongsTo(origin, context, legacy));
        assertTrue(InstanceHistory.belongsTo(new Origin("HTTP", 1, "claims"), context, null));
        assertFalse(InstanceHistory.belongsTo(new Origin("KAFKA", 11, "claims"), json.createObjectNode(), legacy));
        assertNull(InstanceHistory.traceId(context));
    }

    @Test
    void usesCamundaSearchWithCursorAndReturnsOnlyMatchingRootMetadata() throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var requests = new java.util.concurrent.CopyOnWriteArrayList<String>();
        server.createContext("/", exchange -> {
            requests.add(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            var context = Map.of("inboundProfile", origin, "traceContext",
                    Map.of("traceparent", "00-" + trace + "-00f067aa0ba902b7-01"));
            Object item = exchange.getRequestURI().getPath().endsWith("variables/search")
                    ? Map.of("variableKey","123","scopeKey",key,"processInstanceKey",key,
                        "name","workflowContext","value",json.writeValueAsString(context))
                    : Map.of("processInstanceKey",key,"processDefinitionId","claim-process",
                        "processDefinitionVersion",3,"state","ACTIVE","hasIncident",true,
                        "startDate","2026-12-20T10:00:00.000Z");
            var data = json.writeValueAsBytes(Map.of("items",List.of(item),"page", Map.of("totalItems",1)));
            exchange.getResponseHeaders().set("Content-Type","application/json");
            exchange.sendResponseHeaders(200, data.length);
            exchange.getResponseBody().write(data);
            exchange.close();
        });
        server.start();
        try (var client = CamundaClient.newClientBuilder().restAddress(
                URI.create("http://127.0.0.1:" + server.getAddress().getPort())).build()) {
            var api = new InstanceHistory(client, mock(ProfileStore.class), mock(HttpProfiles.class), json);
            var page = api.search(origin, "claim-process", "abc");
            assertEquals(key, page.instances().getFirst().key());
            assertEquals(trace, page.instances().getFirst().traceId());
            assertTrue(page.instances().getFirst().incident());
            assertNull(page.next());
            assertEquals("abc", json.readTree(requests.getFirst()).at("/page/after").asText());
            assertTrue(requests.getFirst().contains("claim-process"));
            assertTrue(requests.getLast().contains(key));
            var result = json.findAndRegisterModules().valueToTree(page);
            assertTrue(result.at("/instances/0/key").isTextual());
            assertFalse(result.at("/instances/0").has("workflowContext"));
        } finally {
            server.stop(0);
        }
    }
}
