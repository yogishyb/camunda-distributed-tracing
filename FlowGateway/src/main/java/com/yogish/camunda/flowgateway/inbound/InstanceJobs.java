package com.yogish.camunda.flowgateway.inbound;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.yogish.camunda.common.worker.WorkerRetry;
import io.camunda.client.CamundaClient;
import io.camunda.client.api.search.enums.IncidentState;
import io.camunda.client.api.search.enums.JobState;
import io.camunda.client.api.search.response.Incident;
import io.camunda.client.api.search.response.Job;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

/** Read Camunda's job index only for instances visible in this connection's history. */
@RestController
@RequestMapping("/api/inbound")
class InstanceJobs {
    private static final int PAGE = 25;
    private final CamundaClient client;
    private final RuntimeProfileResolver profiles;
    private final ProfileInstances history;

    InstanceJobs(CamundaClient client, RuntimeProfileResolver profiles, ProfileInstances history) {
        this.client = client;
        this.profiles = profiles;
        this.history = history;
    }

    record Row(String key, String type, String elementId, String state, Integer retries, boolean incident,
               String failure, @JsonFormat(shape = JsonFormat.Shape.STRING) Instant lastFailureAt,
               Long backoffMs, @JsonFormat(shape = JsonFormat.Shape.STRING) Instant estimatedRetryFrom) {}
    record Jobs(List<Row> jobs, String next, @JsonFormat(shape = JsonFormat.Shape.STRING) Instant observedAt) {}

    @GetMapping("/{source:profiles|http}/{id}/instances/{key}/jobs")
    Jobs jobs(@PathVariable String source, @PathVariable long id, @PathVariable long key,
              @RequestParam(required = false) String after) {
        if (id <= 0 || key <= 0) throw missing();
        var transport = source.equals("profiles") ? RuntimeProfile.Transport.KAFKA : RuntimeProfile.Transport.HTTP;
        var profile = profiles.find(new RuntimeProfile.Ref(transport, id));
        try {
            if (!belongsTo(profile, key)) throw missing();
            var page = client.newJobSearchRequest()
                    .filter(f -> f.processInstanceKey(key))
                    .sort(s -> s.jobKey().desc())
                    .page(p -> {
                        if (after != null) p.after(after);
                        p.limit(PAGE);
                    }).send().join();
            var keys = page.items().stream().map(Job::getJobKey).toList();
            Set<Long> incidents = keys.isEmpty() ? Set.of() : client.newIncidentSearchRequest()
                    .filter(f -> f.processInstanceKey(key).state(IncidentState.ACTIVE).jobKey(k -> k.in(keys)))
                    .page(p -> p.limit(PAGE)).send().join().items().stream()
                    .map(Incident::getJobKey).collect(Collectors.toSet());
            var rows = page.items().stream().map(job -> row(job, incidents.contains(job.getJobKey()))).toList();
            return new Jobs(rows, rows.size() < PAGE ? null : page.page().endCursor(), Instant.now());
        } catch (ResponseStatusException status) {
            throw status;
        } catch (RuntimeException failure) {
            throw new ResponseStatusException(HttpStatus.BAD_GATEWAY, "Job details unavailable", failure);
        }
    }

    private boolean belongsTo(RuntimeProfile profile, long key) {
        if (profile.action() instanceof RuntimeProfile.Callback) return false;
        if (profile.action() instanceof RuntimeProfile.DirectStart) return history.contains(profile.origin(), key);
        return client.newProcessInstanceSearchRequest()
                .filter(f -> f.processInstanceKey(key).variables(Map.of("startHttpProfileId", profile.id())))
                .page(p -> p.limit(1)).send().join().items().stream()
                .anyMatch(i -> i.getProcessInstanceKey() == key
                        && (i.getParentProcessInstanceKey() == null || i.getParentProcessInstanceKey() <= 0));
    }

    static Row row(Job job, boolean incident) {
        boolean failed = job.getState() == JobState.FAILED;
        var retry = failed ? WorkerRetry.parse(job.getType(), job.getErrorMessage()).orElse(null) : null;
        boolean waiting = retry != null && !incident && job.getRetries() != null && job.getRetries() > 0
                && !Boolean.FALSE.equals(job.hasFailedWithRetriesLeft());
        Instant failedAt = failed && job.getLastUpdateTime() != null ? job.getLastUpdateTime().toInstant() : null;
        if (failedAt == null && retry != null) failedAt = retry.estimatedRetryFrom().minusMillis(retry.backoffMs());
        // Never forward arbitrary worker messages, headers or business payloads.
        String reason = null;
        if (retry != null) reason = retry.failure();
        else if (failed || incident) {
            String message = job.getErrorMessage();
            String prefix = job.getType() + " failed: ";
            reason = message != null && message.startsWith(prefix)
                    && message.substring(prefix.length()).matches("[A-Za-z_$][A-Za-z0-9_$]{0,127}Exception")
                    ? message.substring(prefix.length()) : "See failure details in Operate";
        }
        return new Row(job.getJobKey().toString(), job.getType(), job.getElementId(), job.getState().name(),
                job.getRetries(), incident, reason, failedAt, retry == null ? null : retry.backoffMs(),
                waiting ? retry.estimatedRetryFrom() : null);
    }

    private static ResponseStatusException missing() {
        return new ResponseStatusException(HttpStatus.NOT_FOUND, "Instance unavailable for this connection");
    }
}
