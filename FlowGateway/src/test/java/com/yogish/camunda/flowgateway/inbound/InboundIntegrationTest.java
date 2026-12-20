package com.yogish.camunda.flowgateway.inbound;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.yogish.camunda.common.tracing.WorkflowTracing;
import io.camunda.client.CamundaClient;
import io.camunda.client.api.response.ProcessInstanceEvent;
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
        var kafka = new EmbeddedKafkaKraftBroker(1, 1, "claims");
        try (var pg = EmbeddedPostgres.builder().setServerConfig("unix_socket_directories", "").start()) {
            kafka.afterPropertiesSet();
            var ds = pg.getPostgresDatabase();
            var flyway = Flyway.configure().dataSource(ds).load();
            assertEquals(3, flyway.migrate().migrationsExecuted);
            assertEquals(0, flyway.migrate().migrationsExecuted);
            var store = new ProfileStore(new JdbcTemplate(ds));
            var clusters = new Clusters(Map.of("local", kafka.getBrokersAsString()));
            var client = mock(CamundaClient.class, RETURNS_DEEP_STUBS);
            var selected = client.newCreateInstanceCommand().bpmnProcessId("kafka-intake").version(3);
            when(selected.variables(any(ProfileWorkflowStarter.Start.class)).send().join())
                    .thenThrow(new RuntimeException("Temporary broker failure"))
                    .thenReturn(mock(ProcessInstanceEvent.class));
            clearInvocations(selected);
            var history = new ProfileInstances(new JdbcTemplate(ds));
            var tracing = new WorkflowTracing(OpenTelemetry.noop());
            var starter = new ProfileWorkflowStarter(new CamundaWorkflowEngine(client, tracing, history), tracing);
            var listeners = new InboundListeners(store, clusters, new KafkaMessageAdapter(starter));
            var http = new HttpProfiles(new JdbcTemplate(ds));
            var api = new InboundApi(store, listeners, clusters, http);
            var mvc = MockMvcBuilders.standaloneSetup(api).build();
            try (var producer = new KafkaProducer<String,String>(
                    Map.of("bootstrap.servers",kafka.getBrokersAsString()),new StringSerializer(),new StringSerializer())) {
                mvc.perform(post("/api/inbound/messages").contentType("application/json").content("""
                        {"name":"CLAIM_RECEIVED","version":1,"sample":{"claimId":"C001"}}
                        """)).andExpect(status().isCreated());
                var service = mock(InstanceService.class);
                var starts = MockMvcBuilders.standaloneSetup(new InstanceController(service, http)).build();
                mvc.perform(post("/api/inbound/http").contentType("application/json").content("""
                        {"name":"claims","mode":"DIRECT","messageId":1,"workflow":"claim-process","workflowVersion":2}
                        """)).andExpect(status().isCreated());
                starts.perform(post("/ingestion/claims").contentType("application/json").content("{}"))
                        .andExpect(status().isNotFound());
                mvc.perform(put("/api/inbound/http/1/active").contentType("application/json").content("true"))
                        .andExpect(status().isNoContent());
                starts.perform(post("/ingestion/claims").contentType("application/json").content("{}"))
                        .andExpect(status().isOk());
                verify(service).startInstance(argThat(c -> c.workflowName().equals("claim-process")
                        && c.workflowVersion().equals("2") && c.origin().name().equals("claims")
                        && c.incomingMessage().messageName().equals("CLAIM_RECEIVED")));
                starts.perform(multipart("/ingestion/claims").file("payloadFile", "{}".getBytes(StandardCharsets.UTF_8))
                        .param("attributes", "{\"revision\":2}")).andExpect(status().isOk());
                verify(service).startInstance(argThat(c -> c.incomingMessage().attributes().containsKey("revision")
                        && c.incomingMessage().attributes().get("revision").intValue() == 2));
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
                verify(service).publishStartMessage(argThat(c -> c.origin().name().equals("test-MESSAGE_START")
                        && c.incomingMessage().messageName().equals("CLAIM_RECEIVED")));
                verify(service).publishMessage(argThat(c -> c.incomingMessage().messageName().equals("CLAIM_RECEIVED")));
                assertTrue(api.metadata("local").topics().contains("claims"));
                mvc.perform(post("/api/inbound/profiles").contentType("application/json").content("""
                        {"name":"Claims","cluster":"local","topic":"claims","groupId":"claim-test",
                         "messageId":1,"workflow":"kafka-intake","workflowVersion":3}
                        """)).andExpect(status().isCreated());
                assertEquals("Inactive", api.profiles().getFirst().status());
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
                verify(selected, never()).variables(any(ProfileWorkflowStarter.Start.class));
                assertEquals("Listening", api.profiles().getFirst().status());
                String value = "{\"claimId\":\"C001\"}";
                var record = new ProducerRecord<>("claims", "key", value);
                record.headers().add("tenantId", "ACME".getBytes(StandardCharsets.UTF_8));
                producer.send(record).get();
                var captured = ArgumentCaptor.forClass(ProfileWorkflowStarter.Start.class);
                verify(selected, timeout(25000).times(2)).variables(captured.capture());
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
                verify(selected, timeout(15000).times(3)).variables(captured.capture());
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
                listeners.setActive(1, false);
                assertEquals("Inactive", api.profiles().getFirst().status());
            } finally {
                listeners.close();
            }
        } finally {
            kafka.destroy();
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
