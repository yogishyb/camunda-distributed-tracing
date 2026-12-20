package com.yogish.camunda.starterservice.inbound;

import com.yogish.camunda.common.model.WorkflowContext.Origin;
import io.camunda.client.CamundaClient;
import io.camunda.client.api.search.response.ProcessInstance;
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
    private final ProfileInstances history;

    InstanceHistory(CamundaClient client, ProfileStore kafka, HttpProfiles http, ProfileInstances history) {
        this.client = client;
        this.kafka = kafka;
        this.http = http;
        this.history = history;
    }

    record Row(String key, String workflow, Integer version, OffsetDateTime startedAt,
               String state, boolean incident) {}
    record History(List<Row> instances, String next) {}

    @GetMapping("/profiles/{id}/instances")
    History kafka(@PathVariable long id, @RequestParam(required=false) String after) {
        var p = kafka.get(id);
        return search(new Origin("KAFKA", id, p.name()), false, after);
    }

    @GetMapping("/http/{id}/instances")
    History http(@PathVariable long id, @RequestParam(required=false) String after) {
        var p = http.routes(null).stream().filter(r -> r.id() == id).findFirst()
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND));
        if (p.mode() == HttpProfiles.Mode.CALLBACK) return new History(List.of(), null);
        return search(new Origin("HTTP", id, p.name()), p.mode() == HttpProfiles.Mode.MESSAGE_START, after);
    }

    History search(Origin profile, boolean messageStart, String after) {
        if (messageStart) {
            try {
                var page = client.newProcessInstanceSearchRequest()
                        .filter(f -> f.variables(Map.of("startHttpProfileId", profile.id())))
                        .sort(s -> s.startDate().desc().processInstanceKey().desc())
                        .page(p -> {
                            if (after == null) p.limit(PAGE);
                            else p.after(after).limit(PAGE);
                        }).send().join();
                return new History(page.items().stream()
                        .filter(i -> i.getParentProcessInstanceKey() == null || i.getParentProcessInstanceKey() <= 0)
                        .map(InstanceHistory::row).toList(),
                        page.items().size() < PAGE ? null : page.page().endCursor());
            } catch (RuntimeException failure) {
                throw unavailable(failure);
            }
        }

        long cursor;
        try {
            cursor = after == null ? Long.MAX_VALUE : Long.parseLong(after);
        } catch (NumberFormatException invalid) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid history cursor");
        }
        var entries = history.page(profile, cursor, PAGE + 1);
        if (entries.isEmpty()) return new History(List.of(), null);
        var keys = entries.stream().limit(PAGE).map(ProfileInstances.Entry::key).toList();
        String next = entries.size() > PAGE ? Long.toString(entries.get(PAGE - 1).cursor()) : null;
        try {
            var page = client.newProcessInstanceSearchRequest()
                    .filter(f -> f.processInstanceKey(k -> k.in(keys)))
                    .page(p -> p.limit(PAGE)).send().join();
            Map<Long,Row> indexed = new HashMap<>();
            for (var instance : page.items()) indexed.put(instance.getProcessInstanceKey(), row(instance));
            return new History(keys.stream().map(indexed::get).filter(Objects::nonNull).toList(), next);
        } catch (RuntimeException failure) {
            throw unavailable(failure);
        }
    }

    private static Row row(ProcessInstance instance) {
        return new Row(instance.getProcessInstanceKey().toString(), instance.getProcessDefinitionId(),
                instance.getProcessDefinitionVersion(), instance.getStartDate(),
                instance.getState().name(), Boolean.TRUE.equals(instance.getHasIncident()));
    }

    private static ResponseStatusException unavailable(RuntimeException failure) {
        return new ResponseStatusException(HttpStatus.BAD_GATEWAY, "Camunda history unavailable", failure);
    }
}
