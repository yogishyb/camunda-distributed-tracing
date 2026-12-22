package com.yogish.camunda.flowgateway.inbound;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import com.yogish.camunda.common.worker.WorkerRetry;
import io.camunda.client.CamundaClient;
import io.camunda.client.api.search.enums.JobState;
import io.camunda.client.api.search.response.Job;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.Test;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

class InstanceJobsTest {
    private static final long INSTANCE = 9007199254740993L;
    private static final String JOB = "9007199254740997";
    private static final String TYPE = "mail-notification";
    private final RuntimeProfileResolver profiles = mock(RuntimeProfileResolver.class);
    private final ProfileInstances history = mock(ProfileInstances.class);
    private final RuntimeProfile kafka = new RuntimeProfile(1, "payments", false,
            new RuntimeProfile.KafkaSource("local", "in", "payments"),
            new RuntimeProfile.MessageBinding("start", 1), new RuntimeProfile.DirectStart("payment", null));

    @Test
    void readsIndexedJobAndActiveIncidentThroughTheRealClient() throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var requests = new CopyOnWriteArrayList<String>();
        var json = new ObjectMapper();
        var message = TYPE + " failed: MailAuthenticationException [flow-v1 backoff=900000ms estimatedRetryFrom=2026-12-22T21:21:33Z]";
        server.createContext("/", exchange -> {
            String path = exchange.getRequestURI().getPath();
            requests.add(path + " " + new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            List<?> items;
            if (path.endsWith("/jobs/search")) {
                items = List.of(Map.of("jobKey", JOB, "type", TYPE, "elementId", "Notify", "state", "FAILED",
                        "retries", 2, "hasFailedWithRetriesLeft", true, "errorMessage", message,
                        "lastUpdateTime", "2026-12-22T21:06:33Z", "processInstanceKey", Long.toString(INSTANCE)));
            } else if (path.endsWith("/incidents/search")) {
                items = requests.size() == 2 ? List.of() : List.of(Map.of("jobKey", JOB, "state", "ACTIVE"));
            } else {
                items = List.of(Map.of("processInstanceKey", Long.toString(INSTANCE)));
            }
            var data = json.writeValueAsBytes(Map.of("items", items, "page", Map.of("totalItems", items.size())));
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, data.length);
            exchange.getResponseBody().write(data);
            exchange.close();
        });
        server.start();
        try (var client = CamundaClient.newClientBuilder().restAddress(
                URI.create("http://127.0.0.1:" + server.getAddress().getPort())).build()) {
            var api = new InstanceJobs(client, profiles, history);
            var mvc = MockMvcBuilders.standaloneSetup(api).build();
            when(profiles.find(kafka.ref())).thenReturn(kafka);
            when(history.contains(kafka.origin(), INSTANCE)).thenReturn(true);
            mvc.perform(get("/api/inbound/profiles/1/instances/{key}/jobs", INSTANCE).param("after", "a+b="))
                    .andExpect(status().isOk()).andExpect(jsonPath("$.jobs[0].key").value(JOB))
                    .andExpect(jsonPath("$.jobs[0].failure").value("MailAuthenticationException"))
                    .andExpect(jsonPath("$.jobs[0].retries").value(2))
                    .andExpect(jsonPath("$.jobs[0].backoffMs").value(900000))
                    .andExpect(jsonPath("$.jobs[0].estimatedRetryFrom").value("2026-12-22T21:21:33Z"))
                    .andExpect(jsonPath("$.jobs[0].lastFailureAt").value("2026-12-22T21:06:33Z"))
                    .andExpect(jsonPath("$.jobs[0].incident").value(false));
            assertTrue(requests.getFirst().contains(Long.toString(INSTANCE)));
            assertTrue(requests.getFirst().contains("a+b="));
            assertTrue(requests.get(1).contains(JOB) && requests.get(1).contains("ACTIVE"));

            var http = new RuntimeProfile(1, "http", true, new RuntimeProfile.HttpSource(), kafka.message(),
                    new RuntimeProfile.MessageStart());
            when(profiles.find(http.ref())).thenReturn(http);
            mvc.perform(get("/api/inbound/http/1/instances/{key}/jobs", INSTANCE))
                    .andExpect(status().isOk()).andExpect(jsonPath("$.jobs[0].incident").value(true))
                    .andExpect(jsonPath("$.jobs[0].estimatedRetryFrom").doesNotExist());
            assertTrue(requests.get(2).contains("startHttpProfileId") && requests.get(2).contains(Long.toString(INSTANCE)));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void refusesUnrelatedInstancesAndCallbacksBeforeReadingJobs() throws Exception {
        var client = mock(CamundaClient.class);
        var mvc = MockMvcBuilders.standaloneSetup(new InstanceJobs(client, profiles, history)).build();
        var http = new RuntimeProfile(1, "callback", true, new RuntimeProfile.HttpSource(), kafka.message(),
                new RuntimeProfile.Callback());
        when(profiles.find(http.ref())).thenReturn(http);
        when(profiles.find(kafka.ref())).thenReturn(kafka);
        mvc.perform(get("/api/inbound/http/1/instances/123/jobs")).andExpect(status().isNotFound());
        mvc.perform(get("/api/inbound/profiles/1/instances/123/jobs")).andExpect(status().isNotFound());
        verifyNoInteractions(client);
    }

    @Test
    void onlyReportsEstimatesForRetryableFailuresAndNeverExposesRawErrors() {
        var job = mock(Job.class);
        when(job.getJobKey()).thenReturn(1L);
        when(job.getType()).thenReturn(TYPE);
        when(job.getState()).thenReturn(JobState.FAILED);
        when(job.hasFailedWithRetriesLeft()).thenReturn(true);
        when(job.getRetries()).thenReturn(2);
        var start = Instant.now();
        var error = new IllegalArgumentException("private payload");
        String message = WorkerRetry.describe(TYPE, error, Duration.ofSeconds(5), 2);
        assertFalse(message.contains("private payload"));
        when(job.getErrorMessage()).thenReturn(message);
        var row = InstanceJobs.row(job, false);
        assertFalse(row.estimatedRetryFrom().isBefore(start.plusSeconds(5)));
        assertEquals(row.lastFailureAt().plusSeconds(5), row.estimatedRetryFrom());
        when(job.getRetries()).thenReturn(0);
        assertNull(InstanceJobs.row(job, false).estimatedRetryFrom());
        assertFalse(WorkerRetry.describe(TYPE, error, Duration.ofSeconds(5), 0).contains("estimatedRetryFrom"));
        when(job.getRetries()).thenReturn(2);
        when(job.getState()).thenReturn(JobState.COMPLETED);
        assertNull(InstanceJobs.row(job, false).estimatedRetryFrom());
        when(job.getState()).thenReturn(JobState.FAILED);
        when(job.getErrorMessage()).thenReturn(TYPE + " failed: MailAuthenticationException");
        assertNull(InstanceJobs.row(job, false).estimatedRetryFrom());
        assertEquals("MailAuthenticationException", InstanceJobs.row(job, false).failure());
        when(job.getErrorMessage()).thenReturn("private payload");
        assertFalse(InstanceJobs.row(job, false).toString().contains("private payload"));
    }
}
