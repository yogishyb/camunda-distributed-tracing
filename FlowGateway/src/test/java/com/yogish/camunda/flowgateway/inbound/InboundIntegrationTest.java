package com.yogish.camunda.flowgateway.inbound;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.yogish.camunda.common.tracing.WorkflowTracing;
import io.camunda.client.CamundaClient;
import io.camunda.client.api.response.ProcessInstanceEvent;
import io.camunda.client.api.command.ClientStatusException;
import io.grpc.Status;
import java.util.concurrent.atomic.AtomicBoolean;
import org.springframework.test.web.servlet.result.MockMvcResultMatchers;
import io.opentelemetry.api.OpenTelemetry;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import com.yogish.camunda.flowgateway.controller.InstanceController;
import com.yogish.camunda.flowgateway.service.InstanceService;
import com.yogish.camunda.flowgateway.workflow.adapter.camunda.CamundaWorkflowEngine;
import com.yogish.camunda.flowgateway.workflow.WorkflowEngine;
import com.yogish.camunda.common.model.WorkflowContext;
import com.yogish.camunda.common.model.MessageStartVariables;
import java.util.function.Function;
import javax.xml.parsers.DocumentBuilderFactory;
import org.w3c.dom.Element;
import org.mockito.ArgumentCaptor;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class InboundIntegrationTest {
    @Test
    void sampleStartsWithDynamicMessageMapping() throws Exception {
        var factory = DocumentBuilderFactory.newInstance();
        factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
        try (var stream = getClass().getResourceAsStream("/kafka-intake.bpmn")) {
            var doc = factory.newDocumentBuilder().parse(stream);
            var event = (Element) doc.getElementsByTagName("startEvent").item(0);
            var mapping = (Element) event.getElementsByTagName("zeebe:output").item(0);
            assertEquals("=connectionProfileInboundMessage", mapping.getAttribute("source"));
            assertEquals("MESSAGES_DATA", mapping.getAttribute("target"));
        }
    }

    @Test
    void activatedProfileConsumesAndRestoresFromPostgres() throws Exception {
        var kafka = new EmbeddedKafkaKraftBroker(1, 1, "claims", "claims-next");
        try (var pg = EmbeddedPostgres.builder().setServerConfig("unix_socket_directories", "").start()) {
            kafka.afterPropertiesSet();
            var ds = pg.getPostgresDatabase();
            var flyway = Flyway.configure().dataSource(ds).load();
            assertEquals(4, flyway.migrate().migrationsExecuted);
            assertEquals(0, flyway.migrate().migrationsExecuted);
            var store = new ProfileStore(new JdbcTemplate(ds));
            var clusters = new Clusters(Map.of("local", kafka.getBrokersAsString()));
            var client = mock(CamundaClient.class, RETURNS_DEEP_STUBS);
            var selected = client.newCreateInstanceCommand().bpmnProcessId("kafka-intake").version(3);
            var available = new AtomicBoolean(false);
            when(selected.variables(any(BpmnInboundVariables.ProfileStart.class)).send().join())
                    .thenAnswer(invocation -> {
                        if (!available.get()) throw new ClientStatusException(Status.UNAVAILABLE, null);
                        return mock(ProcessInstanceEvent.class);
                    });
            clearInvocations(selected);
            var history = new ProfileInstances(new JdbcTemplate(ds));
            var tracing = new WorkflowTracing(OpenTelemetry.noop());
            var dispatcher = new RuntimeDispatcher(new CamundaWorkflowEngine(client, tracing, history), tracing);
            var http = new HttpProfiles(new JdbcTemplate(ds));
            var resolver = new RuntimeProfileResolver(store, http);
            var failures = new KafkaDeadLetterStore(new JdbcTemplate(ds));
            var processor = new KafkaIngestionProcessor(resolver, new KafkaMessageAdapter(dispatcher), failures);
            var listeners = new InboundListeners(store, clusters, processor, 5000);
            var failureMvc = MockMvcBuilders.standaloneSetup(new KafkaFailureApi(resolver, failures)).build();
            var api = new InboundApi(store, listeners, clusters, http);
            var mvc = MockMvcBuilders.standaloneSetup(api).build();
            try (var producer = new KafkaProducer<String,String>(
                    Map.of("bootstrap.servers",kafka.getBrokersAsString()),new StringSerializer(),new StringSerializer())) {
                mvc.perform(post("/api/inbound/messages").contentType("application/json").content("""
                        {"name":"CLAIM_RECEIVED","version":1,"sample":{"claimId":"C001"}}
                        """)).andExpect(status().isCreated());
                var service = mock(InstanceService.class);
                var httpEngine = mock(WorkflowEngine.class);
                when(httpEngine.start(anyString(), anyString(), any(), any())).thenReturn(new WorkflowEngine.StartResult(123, "claim-process", 2));
                when(httpEngine.publishStartMessage(any())).thenReturn(new WorkflowEngine.MessageReceipt("start", 124));
                when(httpEngine.publishCallback(any())).thenReturn(new WorkflowEngine.MessageReceipt("callback", 125));
                var starts = MockMvcBuilders.standaloneSetup(new InstanceController(service, resolver,
                        new RuntimeDispatcher(httpEngine, tracing))).build();
                mvc.perform(post("/api/inbound/http").contentType("application/json").content("""
                        {"name":"claims","mode":"DIRECT","messageId":1,"workflow":"claim-process","workflowVersion":2}
                        """)).andExpect(status().isCreated());
                starts.perform(post("/ingestion/claims").contentType("application/json").content("{}"))
                        .andExpect(status().isNotFound());
                mvc.perform(put("/api/inbound/http/1/active").contentType("application/json").content("true"))
                        .andExpect(status().isNoContent());
                starts.perform(post("/ingestion/claims").contentType("application/json").content("{}"))
                        .andExpect(status().isOk());
                var originHttp = new WorkflowContext.Origin("HTTP", 1, "claims");
                ArgumentCaptor<Function<WorkflowContext, ?>> httpVariables = ArgumentCaptor.captor();
                verify(httpEngine).start(eq("claim-process"), eq("2"), eq(originHttp), httpVariables.capture());
                var httpStart = (MessageStartVariables) httpVariables.getValue().apply(new WorkflowContext(null, originHttp));
                assertEquals("CLAIM_RECEIVED", httpStart.connectionProfileInboundMessage().get("CLAIM_RECEIVED").messageName());
                starts.perform(multipart("/ingestion/claims").file("payloadFile", "{}".getBytes(StandardCharsets.UTF_8))
                        .param("attributes", "{\"revision\":2}")).andExpect(status().isOk());
                verify(httpEngine, times(2)).start(eq("claim-process"), eq("2"), eq(originHttp), httpVariables.capture());
                var fileStart = (MessageStartVariables) httpVariables.getValue().apply(new WorkflowContext(null, originHttp));
                assertEquals(2, fileStart.connectionProfileInboundMessage().get("CLAIM_RECEIVED").attributes().get("revision").intValue());
                http.activate(1,false);
                starts.perform(post("/ingestion/claims").contentType("application/json").content("{}"))
                        .andExpect(status().isNotFound());
                for (var mode : new HttpProfiles.Mode[]{HttpProfiles.Mode.MESSAGE_START, HttpProfiles.Mode.CALLBACK}) {
                    String alias = "test-" + mode.name();
                    http.add(new HttpProfiles.Create(alias, mode, 1, null, null));
                    var route = http.routes(null).stream().filter(r -> r.name().equals(alias)).findFirst().orElseThrow();
                    http.activate(route.id(), true);
                    starts.perform(post("/messages/" + alias).contentType("application/json").content("""
                            {"correlationKey":"C001","incomingMessage":{"payload":"{}"}}
                            """)).andExpect(status().isAccepted());
                    starts.perform(post("/ingestion/" + alias).contentType("application/json").content("{}"))
                            .andExpect(status().isBadRequest());
                }
                verify(httpEngine).publishStartMessage(argThat(c -> c.origin().name().equals("test-MESSAGE_START")
                        && c.incomingMessage().messageName().equals("CLAIM_RECEIVED")));
                verify(httpEngine).publishCallback(argThat(c -> c.incomingMessage().messageName().equals("CLAIM_RECEIVED")));
                assertTrue(api.metadata("local").topics().contains("claims"));
                mvc.perform(post("/api/inbound/profiles").contentType("application/json").content("""
                        {"name":"Claims","cluster":"local","topic":"claims","groupId":"claim-test",
                         "messageId":1,"workflow":"kafka-intake","workflowVersion":3}
                        """)).andExpect(status().isCreated());
                assertEquals("Inactive", api.profiles().getFirst().status());
                // Kafka and HTTP may share a numeric ID but are distinct runtime profiles.
                var kafkaProfile = resolver.find(new RuntimeProfile.Ref(RuntimeProfile.Transport.KAFKA, 1));
                var httpProfile = resolver.find(new RuntimeProfile.Ref(RuntimeProfile.Transport.HTTP, 1));
                assertNotEquals(kafkaProfile.ref(), httpProfile.ref());
                assertEquals(new RuntimeProfile.DirectStart("kafka-intake", 3), kafkaProfile.action());
                assertEquals(new RuntimeProfile.DirectStart("claim-process", 2), httpProfile.action());
                assertEquals(kafkaProfile.message(), httpProfile.message());
                mvc.perform(put("/api/inbound/profiles/1/active").contentType("application/json")
                        .content("true")).andExpect(status().isNoContent());
                awaitListening(api);
                producer.send(new ProducerRecord<String,String>("claims", "deleted", null)).get();
                try (var admin = Admin.create(Map.of("bootstrap.servers", kafka.getBrokersAsString()))) {
                    var partition = new TopicPartition("claims", 0);
                    await().atMost(Duration.ofSeconds(15)).until(() -> {
                        var offsets = admin.listConsumerGroupOffsets("claim-test").partitionsToOffsetAndMetadata().get();
                        return offsets.containsKey(partition) && offsets.get(partition).offset() == 1L;
                    });
                }
                verify(selected, never()).variables(any(BpmnInboundVariables.ProfileStart.class));
                var nullRow = failures.page(1, Long.MAX_VALUE, 10).getFirst();
                assertEquals("NULL_PAYLOAD", nullRow.code());
                assertEquals(KafkaDeadLetterStore.State.REJECTED, nullRow.state());
                assertNull(nullRow.payloadBytes());
                assertFalse(nullRow.retryable());
                assertEquals("Listening", api.profiles().getFirst().status());
                String value = "{\"claimId\":\"C001\"}";
                var record = new ProducerRecord<>("claims", "key", value);
                record.headers().add("tenantId", "ACME".getBytes(StandardCharsets.UTF_8));
                record.headers().add("binary", new byte[]{(byte) 0xff});
                record.headers().add("binary", null);
                producer.send(record).get();
                var key = new KafkaDeadLetterStore.RecordKey(1, "local", "claim-test", "claims", 0, 1);
                await().atMost(Duration.ofSeconds(15)).until(() ->
                        failures.state(key).orElse(null) == KafkaDeadLetterStore.State.RETRY_PENDING);
                await().atMost(Duration.ofSeconds(15)).until(() ->
                        failures.page(1, Long.MAX_VALUE, 10).getFirst().failureAttempts() >= 2);
                assertEquals(1L, committedOffset(kafka, "claims"));
                assertEquals(2, failures.page(1, Long.MAX_VALUE, 10).size());
                var db = new JdbcTemplate(ds);
                assertArrayEquals(value.getBytes(StandardCharsets.UTF_8), db.queryForObject(
                        "select payload from kafka_dead_letter where profile_id=1 and record_offset=1", byte[].class));
                assertArrayEquals("key".getBytes(StandardCharsets.UTF_8), db.queryForObject(
                        "select record_key from kafka_dead_letter where profile_id=1 and record_offset=1", byte[].class));
                var headers = new ObjectMapper().readTree(db.queryForObject(
                        "select headers::text from kafka_dead_letter where profile_id=1 and record_offset=1", String.class));
                assertEquals("/w==", headers.get(1).get("valueBase64").asText());
                assertTrue(headers.get(2).get("valueBase64").isNull());
                var pending = failures.page(1, Long.MAX_VALUE, 10).getFirst();
                assertEquals("CAMUNDA_UNAVAILABLE", pending.code());
                assertTrue(pending.retryable());
                assertTrue(pending.outcomeUnknown());
                failureMvc.perform(get("/api/inbound/profiles/1/failures").param("limit", "1"))
                        .andExpect(status().isOk())
                        .andExpect(MockMvcResultMatchers.jsonPath("$.failures[0].state").value("RETRY_PENDING"))
                        .andExpect(MockMvcResultMatchers.jsonPath("$.failures[0].reason").value("Camunda is unavailable"))
                        .andExpect(MockMvcResultMatchers.jsonPath("$.failures[0].payload").doesNotExist())
                        .andExpect(MockMvcResultMatchers.jsonPath("$.next").exists());
                available.set(true);
                await().atMost(Duration.ofSeconds(20)).until(() ->
                        failures.state(key).orElse(null) == KafkaDeadLetterStore.State.RECOVERED);
                await().atMost(Duration.ofSeconds(10)).until(() -> committedOffset(kafka, "claims") == 2L);
                var captured = ArgumentCaptor.forClass(BpmnInboundVariables.ProfileStart.class);
                verify(selected, atLeast(2)).variables(captured.capture());
                int attempts = captured.getAllValues().size();
                var first = captured.getAllValues().getFirst().connectionProfileInboundMessage().get("CLAIM_RECEIVED");
                assertEquals(first.messageId(), captured.getValue().connectionProfileInboundMessage().get("CLAIM_RECEIVED").messageId());
                var message = captured.getValue().connectionProfileInboundMessage().get("CLAIM_RECEIVED");
                assertEquals(value, message.payload());
                assertEquals("ACME", message.headers().get("tenantId"));
                assertEquals("Claims", message.connectionProfileName());
                assertEquals("Claims", captured.getValue().workflowContext().inboundProfile().name());
                assertEquals("claims", message.sourceMetadata().topic());
                assertTrue(new ObjectMapper().findAndRegisterModules().valueToTree(captured.getValue())
                        .at("/connectionProfileInboundMessage/CLAIM_RECEIVED/payload").isTextual());
                var origin = captured.getValue().workflowContext().inboundProfile();
                await().atMost(Duration.ofSeconds(5)).until(() -> history.page(origin, Long.MAX_VALUE, 2).size() == 1);
                long firstCursor = history.page(origin, Long.MAX_VALUE, 2).getFirst().cursor();
                history.record(origin, 101);
                history.record(origin, 101);
                history.record(new com.yogish.camunda.common.model.WorkflowContext.Origin("HTTP", origin.id(), origin.name()), 102);
                var entries = history.page(origin, Long.MAX_VALUE, 5);
                assertEquals(2, entries.size());
                assertEquals(101, entries.getFirst().key());
                assertEquals(firstCursor, history.page(origin, entries.getFirst().cursor(), 1).getFirst().cursor());
                listeners.close();
                listeners.restore();
                awaitListening(api);
                producer.send(new ProducerRecord<>("claims", "key2", value)).get();
                verify(selected, timeout(15000).times(attempts + 1)).variables(captured.capture());
                assertEquals(2L, captured.getValue().connectionProfileInboundMessage().get("CLAIM_RECEIVED")
                        .sourceMetadata().offset());
                store.activate(1, false);
                listeners.reconcile();
                assertFalse(store.get(1).active());
                assertEquals("Inactive", api.profiles().getFirst().status());
                store.activate(1, true);
                // Before reconciliation an externally activated profile has no listener.
                assertEquals("Stopped", api.profiles().getFirst().status());
                listeners.reconcile();
                awaitListening(api);
                // Source edits are not currently exposed by the legacy API, but reconciliation
                // must not continue listening to a stale source if the persisted row changes.
                new JdbcTemplate(ds).update("update inbound_profile set topic=? where id=?", "claims-next", 1L);
                listeners.reconcile();
                awaitListening(api);
                producer.send(new ProducerRecord<>("claims-next", "new-key", value)).get();
                verify(selected, timeout(15000).times(attempts + 2)).variables(captured.capture());
                assertEquals("claims-next", captured.getValue().connectionProfileInboundMessage().get("CLAIM_RECEIVED")
                        .sourceMetadata().topic());
                await().atMost(Duration.ofSeconds(10)).until(() -> committedOffset(kafka, "claims-next") == 1L);
                // Explicit discard is a durable operator disposition, not a direct offset commit.
                available.set(false);
                producer.send(new ProducerRecord<>("claims-next", "discard", value)).get();
                var discardKey = new KafkaDeadLetterStore.RecordKey(1, "local", "claim-test", "claims-next", 0, 1);
                await().atMost(Duration.ofSeconds(15)).until(() ->
                        failures.state(discardKey).orElse(null) == KafkaDeadLetterStore.State.RETRY_PENDING);
                assertEquals(1L, committedOffset(kafka, "claims-next"));
                var toDiscard = failures.page(1, Long.MAX_VALUE, 1).getFirst();
                failureMvc.perform(post("/api/inbound/profiles/1/failures/" + toDiscard.id() + "/discard")
                        .contentType("application/json").content("{\"reason\":\"Cancelled source record\"}"))
                        .andExpect(status().isNoContent());
                await().atMost(Duration.ofSeconds(20)).until(() -> committedOffset(kafka, "claims-next") == 2L);
                assertEquals(KafkaDeadLetterStore.State.DISCARDED, failures.state(discardKey).orElseThrow());
                assertEquals("Cancelled source record", failures.get(1, Long.parseLong(toDiscard.id())).orElseThrow().operatorReason());
                failureMvc.perform(post("/api/inbound/profiles/1/failures/" + toDiscard.id() + "/discard")
                        .contentType("application/json").content("{\"reason\":\"Repeated discard\"}"))
                        .andExpect(status().isConflict());
                listeners.setActive(1, false);
                assertEquals("Inactive", api.profiles().getFirst().status());
            } finally {
                listeners.close();
            }
        } finally {
            kafka.destroy();
        }
    }

    private long committedOffset(EmbeddedKafkaKraftBroker kafka, String topic) throws Exception {
        try (var admin = Admin.create(Map.of("bootstrap.servers", kafka.getBrokersAsString()))) {
            var offsets = admin.listConsumerGroupOffsets("claim-test").partitionsToOffsetAndMetadata().get();
            var offset = offsets.get(new TopicPartition(topic, 0));
            return offset == null ? -1 : offset.offset();
        }
    }

    private void awaitListening(InboundApi api) throws InterruptedException {
        long end = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (System.nanoTime() < end) {
            if ("Listening".equals(api.profiles().getFirst().status())) return;
            Thread.sleep(100);
        }
        fail("No partition assigned");
    }
}
