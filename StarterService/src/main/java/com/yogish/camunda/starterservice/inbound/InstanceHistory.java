package com.yogish.camunda.starterservice.inbound;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.yogish.camunda.common.model.WorkflowContext.Origin;
import io.camunda.client.CamundaClient;
import io.camunda.client.api.search.response.ProcessInstance;
import io.camunda.client.api.search.response.Variable;
import java.time.OffsetDateTime;
import java.util.*;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

/** Read Camunda's indexed instances. A publish acknowledgement is not a process instance. */
@RestController
@RequestMapping("/api/inbound")
class InstanceHistory {
    private static final int PAGE = 25;
    private final CamundaClient client;
    private final ProfileStore kafka;
    private final HttpProfiles http;
    private final ObjectMapper json;

    InstanceHistory(CamundaClient client, ProfileStore kafka, HttpProfiles http, ObjectMapper json) {
        this.client = client;
        this.kafka = kafka;
        this.http = http;
        this.json = json;
    }

    record Row(String key, String workflow, Integer version, OffsetDateTime startedAt,
               String state, boolean incident, String traceId) {}
    record History(List<Row> instances, String next) {}

    @GetMapping("/profiles/{id}/instances")
    History kafka(@PathVariable long id, @RequestParam(required=false) String after) {
        var p = kafka.get(id);
        return search(new Origin("KAFKA", id, p.name()), p.workflow(), after);
    }

    @GetMapping("/http/{id}/instances")
    History http(@PathVariable long id, @RequestParam(required=false) String after) {
        var p = http.routes(null).stream().filter(r -> r.id() == id).findFirst()
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND));
        if (p.mode() == HttpProfiles.Mode.CALLBACK) return new History(List.of(), null);
        return search(new Origin("HTTP", id, p.name()), p.workflow(), after);
    }

    History search(Origin profile, String workflow, String after) {
        try {
            var query = client.newProcessInstanceSearchRequest();
            if (workflow != null) query.filter(f -> f.processDefinitionId(workflow));
            var page = query.sort(s -> s.startDate().desc().processInstanceKey().desc())
                    .page(p -> {
                        if (after == null) p.limit(PAGE);
                        else p.after(after).limit(PAGE);
                    }).send().join();
            var candidates = page.items().stream()
                    .filter(i -> i.getParentProcessInstanceKey() == null || i.getParentProcessInstanceKey() <= 0)
                    .toList();
            var keys = candidates.stream().map(ProcessInstance::getProcessInstanceKey).toList();
            var contexts = roots(keys, "workflowContext");
            // Older Kafka starts already carry the profile name in the original input.
            var legacy = "KAFKA".equals(profile.transport())
                    ? roots(keys.stream().filter(k -> !contexts.getOrDefault(k, json.missingNode())
                            .hasNonNull("inboundProfile")).toList(), "connectionProfileInboundMessage")
                    : Map.<Long,JsonNode>of();
            List<Row> rows = new ArrayList<>();
            for (ProcessInstance instance : candidates) {
                Long key = instance.getProcessInstanceKey();
                JsonNode context = contexts.getOrDefault(key, json.missingNode());
                if (!belongsTo(profile, context, legacy.get(key))) continue;
                rows.add(new Row(key.toString(), instance.getProcessDefinitionId(),
                        instance.getProcessDefinitionVersion(), instance.getStartDate(),
                        instance.getState().name(), Boolean.TRUE.equals(instance.getHasIncident()), traceId(context)));
            }
            return new History(rows, page.items().size() < PAGE ? null : page.page().endCursor());
        } catch (RuntimeException failure) {
            throw new ResponseStatusException(HttpStatus.BAD_GATEWAY, "Camunda history unavailable", failure);
        }
    }

    private Map<Long,JsonNode> roots(List<Long> keys, String name) {
        Map<Long,JsonNode> values = new HashMap<>();
        if (keys.isEmpty()) return values;
        String cursor = null;
        do {
            String next = cursor;
            var variables = client.newVariableSearchRequest()
                    .filter(f -> f.name(name).processInstanceKey(k -> k.in(keys)))
                    .sort(s -> s.variableKey().desc())
                    .page(p -> {
                        if (next == null) p.limit(PAGE);
                        else p.after(next).limit(PAGE);
                    }).withFullValues().send().join();
            for (Variable v : variables.items()) {
                if (!Objects.equals(v.getScopeKey(), v.getProcessInstanceKey())) continue;
                try {
                    if (v.getValue() != null) values.put(v.getProcessInstanceKey(), json.readTree(v.getValue()));
                } catch (JsonProcessingException malformed) {
                    // Foreign process models can use the same variable name for plain text.
                }
            }
            cursor = variables.items().size() < PAGE ? null : variables.page().endCursor();
        } while (cursor != null && values.size() < keys.size());
        return values;
    }

    static boolean belongsTo(Origin p, JsonNode context, JsonNode legacy) {
        var origin = context.path("inboundProfile");
        if (context.hasNonNull("inboundProfile")) {
            return p.transport().equals(origin.path("transport").asText()) && p.id() == origin.path("id").asLong()
                    && p.name().equals(origin.path("name").asText());
        }
        if (!"KAFKA".equals(p.transport()) || legacy == null || !legacy.isObject()) return false;
        for (JsonNode message : legacy) {
            if ("KAFKA".equals(message.path("sourceType").asText())
                    && p.name().equals(message.path("connectionProfileName").asText())
                    && message.path("messageId").asText().startsWith(p.id() + ":")) return true;
        }
        return false;
    }

    static String traceId(JsonNode context) {
        String parent = context.path("traceContext").path("traceparent").asText("");
        if (!parent.matches("[a-f0-9]{2}-[a-f0-9]{32}-[a-f0-9]{16}-[a-f0-9]{2}")) return null;
        String trace = parent.substring(3,35);
        return trace.equals("0".repeat(32)) ? null : trace;
    }
}
