package com.yogish.camunda.flowgateway.inbound;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.yogish.camunda.common.tracing.WorkflowTracing;
import io.camunda.client.CamundaClient;
import io.camunda.client.api.response.ProcessInstanceEvent;
import io.camunda.client.api.command.ClientStatusException;
import io.grpc.Status;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.TimeUnit;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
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
    void activatedProfileConsumesAndRequiresExplicitRestart() throws Exception {
        var kafka = new EmbeddedKafkaKraftBroker(1, 1, "claims", "claims-next");
        try (var pg = EmbeddedPostgres.builder().setServerConfig("unix_socket_directories", "").start()) {
            kafka.afterPropertiesSet();
            var ds = pg.getPostgresDatabase();
            var flyway = Flyway.configure().dataSource(ds).load();
            assertEquals(7, flyway.migrate().migrationsExecuted);
            assertEquals(0, flyway.migrate().migrationsExecuted);
            var store = new ProfileStore(new JdbcTemplate(ds));
            var clusters = new Clusters(Map.of("local", kafka.getBrokersAsString()));
            var client = mock(CamundaClient.class, RETURNS_DEEP_STUBS);
            var selected = client.newCreateInstanceCommand().bpmnProcessId("kafka-intake").version(3);
            var available = new AtomicBoolean(false);
            var rejected = new AtomicBoolean(false);
            var sequence = new AtomicLong(100);
            when(selected.variables(any(BpmnInboundVariables.ProfileStart.class)).requestTimeout(any()).send()
                    .join(anyLong(),eq(TimeUnit.MILLISECONDS))).thenAnswer(invocation -> {
                        if (rejected.get()) throw new ClientStatusException(Status.INVALID_ARGUMENT, null);
                        if (!available.get()) throw new ClientStatusException(Status.UNAVAILABLE, null);
                        var result=mock(ProcessInstanceEvent.class);
                        when(result.getProcessInstanceKey()).thenReturn(sequence.incrementAndGet());
                        when(result.getBpmnProcessId()).thenReturn("kafka-intake");
                        when(result.getVersion()).thenReturn(3);
                        return result;
                    });
            clearInvocations(selected);
            var history = new ProfileInstances(new JdbcTemplate(ds));
            var tracing = new WorkflowTracing(OpenTelemetry.noop());
            var dispatcher = new RuntimeDispatcher(new CamundaWorkflowEngine(client, tracing, history), tracing);
            var http = new HttpProfiles(new JdbcTemplate(ds));
            var resolver = new RuntimeProfileResolver(store, http);
            var failures = new KafkaDeadLetterStore(new JdbcTemplate(ds));
            var db = new JdbcTemplate(ds);
            var manager = new DataSourceTransactionManager(ds);
            var limits = new RecoveryLimits(100,60000,500,5000,300000,300000,120000,30000,30000,3000,3);
            var policies = new RecoveryPolicyStore(db,limits,manager);
            var ledger = new IngestionLedger(db,manager,policies,limits);
            var lookup = mock(CamundaIngestionLookup.class);
            when(lookup.find(any())).thenReturn(new CamundaIngestionLookup.Result(CamundaIngestionLookup.Kind.NOT_FOUND,null,"Not indexed"));
            var worker = new IngestionReconciliation(ledger,lookup,limits);
            var processor = new KafkaIngestionProcessor(resolver, new KafkaMessageAdapter(dispatcher), failures,ledger,lookup);
            var listeners = new InboundListeners(store, clusters, processor, 500);
            var failureMvc = MockMvcBuilders.standaloneSetup(new IngestionRecoveryApi(resolver,policies,limits,ledger,lookup)).build();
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
                var httpDispatcher=new RuntimeDispatcher(httpEngine,tracing);
                var httpIdempotency=new HttpIdempotency(db,manager,limits,httpDispatcher,lookup,GatewayMetrics.standalone());
                var starts = MockMvcBuilders.standaloneSetup(new InstanceController(service, resolver,
                        httpDispatcher,httpIdempotency),new HttpIdempotencyApi(httpIdempotency)).build();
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
                for(int i=0;i<2;i++) starts.perform(post("/ingestion/claims").contentType("application/json")
                        .header("Idempotency-Key","http-key").content("{}")).andExpect(status().isOk());
                verify(httpEngine,times(3)).start(eq("claim-process"),eq("2"),eq(originHttp),httpVariables.capture());
                var keyedHttp=(BpmnInboundVariables.HttpStart)httpVariables.getValue().apply(new WorkflowContext(null,originHttp));
                assertEquals(IngestionIdentity.hash("HTTP_DIRECT","1","http-key"),keyedHttp.flowIngestionId());
                starts.perform(get("/api/inbound/http/1/idempotency").param("action","DIRECT").header("Idempotency-Key","http-key"))
                        .andExpect(status().isOk()).andExpect(MockMvcResultMatchers.jsonPath("$.status").value("ACCEPTED"));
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
                         "messageId":1,"workflow":"kafka-intake","workflowVersion":3,"concurrency":2}
                        """)).andExpect(status().isCreated());
                assertEquals("Inactive", api.profiles().getFirst().status());
                failureMvc.perform(get("/api/inbound/profiles/1/recovery-policy/limits"))
                        .andExpect(status().isOk()).andExpect(MockMvcResultMatchers.jsonPath("$.defaults.deduplication").value("RECORD"));
                failureMvc.perform(put("/api/inbound/profiles/1/recovery-policy").contentType("application/json")
                        .content("{\"deduplication\":\"RECORD\",\"initialDelayMs\":1,\"maxDelayMs\":5000,\"reviewAfterMs\":300000}"))
                        .andExpect(status().isBadRequest());
                failureMvc.perform(put("/api/inbound/profiles/1/recovery-policy").contentType("application/json")
                        .content("{\"deduplication\":\"RECORD\",\"initialDelayMs\":500,\"maxDelayMs\":5000,\"reviewAfterMs\":300000}"))
                        .andExpect(status().isNoContent());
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
                assertEquals(2, listeners.localConsumerCount());
                listeners.setActive(1,true); // idempotent local start
                assertEquals(2,listeners.localConsumerCount());
                var otherPod=new InboundListeners(store,clusters,processor,500);
                try {
                    assertEquals("Stopped",otherPod.status(store.get(1)));
                    assertEquals(409,assertThrows(org.springframework.web.server.ResponseStatusException.class,
                            ()->otherPod.setActive(1,false)).getStatusCode().value());
                    assertTrue(store.get(1).active());
                } finally { otherPod.close(); }
                producer.send(new ProducerRecord<String,String>("claims", "deleted", null)).get();
                try (var admin = Admin.create(Map.of("bootstrap.servers", kafka.getBrokersAsString()))) {
                    var partition = new TopicPartition("claims", 0);
                    await().atMost(Duration.ofSeconds(15)).until(() -> {
                        var offsets = admin.listConsumerGroupOffsets("claim-test").partitionsToOffsetAndMetadata().get();
                        return offsets.containsKey(partition) && offsets.get(partition).offset() == 1L;
                    });
                }
                verify(selected, never()).variables(any(BpmnInboundVariables.ProfileStart.class));
                var nullId = db.queryForObject("select ingestion_id from ingestion_record where failure_code='NULL_PAYLOAD'",String.class);
                assertEquals(IngestionLedger.Status.SYSTEM_REJECTED,ledger.get(1,nullId).orElseThrow().status());
                assertEquals("Listening", api.profiles().getFirst().status());
                String value = "{\"claimId\":\"C001\"}";
                var record = new ProducerRecord<>("claims", "key", value);
                record.headers().add("tenantId", "ACME".getBytes(StandardCharsets.UTF_8));
                record.headers().add("binary", new byte[]{(byte) 0xff});
                record.headers().add("binary", null);
                producer.send(record).get();
                // Unknown outcomes durably hand off to the ledger and commit, even while Camunda is down.
                await().atMost(Duration.ofSeconds(15)).until(() -> committedOffset(kafka,"claims")==2L);
                var failedId=db.queryForObject("select ingestion_id from ingestion_record where status='UNKNOWN_RETRY_SCHEDULED'",String.class);
                assertEquals("CAMUNDA_UNAVAILABLE",ledger.get(1,failedId).orElseThrow().failureCode());
                assertArrayEquals(value.getBytes(StandardCharsets.UTF_8),db.queryForObject(
                        "select failed_payload from ingestion_record where ingestion_id=?",byte[].class,failedId));
                assertArrayEquals("key".getBytes(StandardCharsets.UTF_8),db.queryForObject(
                        "select failed_key from ingestion_record where ingestion_id=?",byte[].class,failedId));
                var headers = new ObjectMapper().readTree(db.queryForObject(
                        "select failed_headers::text from ingestion_record where ingestion_id=?",String.class,failedId));
                assertEquals("/w==",headers.get(1).get("valueBase64").asText());
                assertTrue(headers.get(2).get("valueBase64").isNull());
                failureMvc.perform(get("/api/inbound/profiles/1/ingestions").param("limit","1").param("failuresOnly","true"))
                        .andExpect(status().isOk())
                        .andExpect(MockMvcResultMatchers.jsonPath("$.records[0].status").value("UNKNOWN_RETRY_SCHEDULED"))
                        .andExpect(MockMvcResultMatchers.jsonPath("$.records[0].failedPayload").doesNotExist())
                        .andExpect(MockMvcResultMatchers.jsonPath("$.next").exists());

                // Subsequent records proceed before the uncertain one is reconciled.
                available.set(true);
                producer.send(new ProducerRecord<>("claims","another",value)).get();
                await().atMost(Duration.ofSeconds(15)).until(() -> committedOffset(kafka,"claims")==3L);
                assertEquals(IngestionLedger.Status.UNKNOWN_RETRY_SCHEDULED,ledger.get(1,failedId).orElseThrow().status());
                var captured=ArgumentCaptor.forClass(BpmnInboundVariables.ProfileStart.class);
                verify(selected,times(2)).variables(captured.capture());
                var first=captured.getAllValues().getFirst();
                assertEquals(failedId,first.flowIngestionId());
                assertEquals(value,first.connectionProfileInboundMessage().get("CLAIM_RECEIVED").payload());
                assertEquals("ACME",first.connectionProfileInboundMessage().get("CLAIM_RECEIVED").headers().get("tenantId"));
                assertEquals("Claims",first.workflowContext().inboundProfile().name());
                assertEquals("claims",first.connectionProfileInboundMessage().get("CLAIM_RECEIVED").sourceMetadata().topic());
                when(lookup.find(any())).thenReturn(new CamundaIngestionLookup.Result(CamundaIngestionLookup.Kind.FOUND,9001L,null));
                db.update("update ingestion_record set next_check_at=now() where ingestion_id=?",failedId);
                worker.runOnce();
                assertEquals(IngestionLedger.Status.ACCEPTED,ledger.get(1,failedId).orElseThrow().status());
                assertEquals("9001",ledger.get(1,failedId).orElseThrow().instanceKey());
                verify(selected,times(2)).variables(any(BpmnInboundVariables.ProfileStart.class));
                var origin=first.workflowContext().inboundProfile();
                assertEquals(2,history.page(origin,Long.MAX_VALUE,10).size());

                // A definitive command rejection remains a Kafka retry until accepted.
                rejected.set(true);
                producer.send(new ProducerRecord<>("claims","reject",value)).get();
                await().atMost(Duration.ofSeconds(15)).until(()->Boolean.TRUE.equals(db.queryForObject(
                        "select exists(select 1 from ingestion_record where status='RETRY_PENDING')",Boolean.class)));
                assertEquals(3L,committedOffset(kafka,"claims"));
                rejected.set(false);
                await().atMost(Duration.ofSeconds(15)).until(()->committedOffset(kafka,"claims")==4L);
                listeners.close();
                // A restart does not restore a listener automatically.
                assertEquals("Stopped",api.profiles().getFirst().status());
                listeners.setActive(1,true);
                awaitListening(api);
                producer.send(new ProducerRecord<>("claims","key2",value)).get();
                await().atMost(Duration.ofSeconds(15)).until(()->committedOffset(kafka,"claims")==5L);
                listeners.setActive(1,false);
                assertFalse(store.get(1).active());
                assertEquals("Inactive",api.profiles().getFirst().status());
                listeners.setActive(1,true);
                awaitListening(api);
                listeners.setActive(1,false);
                db.update("update inbound_profile set topic=? where id=?","claims-next",1L);
                listeners.setActive(1,true);
                awaitListening(api);
                producer.send(new ProducerRecord<>("claims-next","next",value)).get();
                await().atMost(Duration.ofSeconds(15)).until(()->committedOffset(kafka,"claims-next")==1L);
                available.set(false);
                producer.send(new ProducerRecord<>("claims-next","unknown",value)).get();
                await().atMost(Duration.ofSeconds(15)).until(()->committedOffset(kafka,"claims-next")==2L);
                var manualId=db.queryForObject("select ingestion_id from ingestion_record where status='UNKNOWN_RETRY_SCHEDULED'",String.class);
                when(lookup.find(any())).thenReturn(new CamundaIngestionLookup.Result(CamundaIngestionLookup.Kind.NOT_FOUND,null,"Not indexed"));
                db.update("update ingestion_record set next_check_at=now(),review_deadline=now() where ingestion_id=?",manualId);
                worker.runOnce();
                assertEquals(IngestionLedger.Status.MANUAL_REVIEW_REQUIRED,ledger.get(1,manualId).orElseThrow().status());
                failureMvc.perform(post("/api/inbound/profiles/1/ingestions/"+manualId+"/resolve")
                        .contentType("application/json").content("{\"action\":\"REJECT\",\"reason\":\"Closed by operator\"}"))
                        .andExpect(status().isNoContent());
                assertEquals(IngestionLedger.Status.OPERATOR_REJECTED,ledger.get(1,manualId).orElseThrow().status());
                assertEquals(2L,committedOffset(kafka,"claims-next"));
                worker.close();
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
