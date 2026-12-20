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
    @Test
    void historyFailureDoesNotRetryAnAcceptedWorkflow() {
        var db = mock(org.springframework.jdbc.core.JdbcTemplate.class);
        when(db.update(anyString(), eq("KAFKA"), eq(1L), eq(123L)))
                .thenThrow(new org.springframework.dao.DataAccessResourceFailureException("offline"));
        var store = new ProfileInstances(db);
        assertDoesNotThrow(() -> store.record(origin, 123L));
        verify(db).update(anyString(), eq("KAFKA"), eq(1L), eq(123L));
    }

    @Test
    void usesCamundaSearchWithCursorAndReturnsOnlyMatchingRootMetadata() throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var requests = new java.util.concurrent.CopyOnWriteArrayList<String>();
        server.createContext("/", exchange -> {
            requests.add(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            Object item = Map.of("processInstanceKey",key,"processDefinitionId","claim-process",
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
            var store = mock(ProfileInstances.class);
            when(store.page(origin, 42, 26)).thenReturn(List.of(new ProfileInstances.Entry(30, Long.parseLong(key))));
            var api = new InstanceHistory(client, mock(ProfileStore.class), mock(HttpProfiles.class), store);
            var page = api.search(origin, false, "42");
            assertEquals(key, page.instances().getFirst().key());
            assertEquals(1, requests.size());
            assertTrue(page.instances().getFirst().incident());
            assertNull(page.next());
            assertTrue(requests.getLast().contains(key));
            var result = json.findAndRegisterModules().valueToTree(page);
            assertTrue(result.at("/instances/0/key").isTextual());
            assertFalse(result.at("/instances/0").has("workflowContext"));
            assertFalse(result.at("/instances/0").has("traceId"));
            api.search(new Origin("HTTP", 12, "test"), true, null);
            assertTrue(requests.getLast().contains("startHttpProfileId"));
            assertEquals(2, requests.size());
        } finally {
            server.stop(0);
        }
    }
}
