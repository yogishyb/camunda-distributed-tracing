package com.yogish.camunda.flowgateway.inbound;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.yogish.camunda.flowgateway.error.FailureCode;
import com.yogish.camunda.flowgateway.error.GatewayException;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.*;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.web.server.ResponseStatusException;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class IngestionLedgerIntegrationTest {
    @Test void crossPartitionDeduplicationLeaseFencingAndReconciliation() throws Exception {
        try(var pg=EmbeddedPostgres.builder().setServerConfig("unix_socket_directories","").start()) {
            var ds=pg.getPostgresDatabase(); Flyway.configure().dataSource(ds).load().migrate();
            var db=new JdbcTemplate(ds);var tx=new DataSourceTransactionManager(ds);
            var profileStore=new ProfileStore(db);
            profileStore.add(new Definition("EVENT",1,"",new ObjectMapper().readTree("{}")));
            profileStore.add(new NewProfile("Events","local","events","group",1,"workflow",1));
            var limits=new RecoveryLimits(10,1000,10,100,5000,5000,120000,30000,30000,3000,3);
            var policies=new RecoveryPolicyStore(db,limits,tx);
            var policy=new RecoveryPolicy(RecoveryPolicy.Mode.TOPIC,RecoveryPolicy.IdSource.JSON_POINTER,"/eventId",10,100,5000);
            assertThrows(ResponseStatusException.class,()->policies.put(1,new RecoveryPolicy(
                    RecoveryPolicy.Mode.TOPIC,RecoveryPolicy.IdSource.JSON_POINTER,"/eventId",1,100,5000)));
            policies.put(1,policy);
            profileStore.activate(1,true);
            assertThrows(ResponseStatusException.class,()->policies.put(1,policy));
            var source=new RuntimeProfile.KafkaSource("local","events","group");
            var route=RuntimeProfileResolver.toRuntime(profileStore.get(1));
            var ledger=new IngestionLedger(db,tx,policies,limits);
            var a=record(0,105,"{\"eventId\":\"E1\",\"amount\":10}");
            var b=record(1,203,"{\"eventId\":\"E1\",\"amount\":10}");
            try(var executor=Executors.newFixedThreadPool(2)) {
                var one=executor.submit(()->ledger.claim(route,source,a,false));
                var two=executor.submit(()->ledger.claim(route,source,b,false));
                var x=one.get(10,TimeUnit.SECONDS);var y=two.get(10,TimeUnit.SECONDS);
                assertEquals(x.entry().id(),y.entry().id());
                assertNotEquals(x.decision(),y.decision());
                assertTrue(x.decision()==IngestionLedger.Decision.DISPATCH || y.decision()==IngestionLedger.Decision.DISPATCH);
                assertTrue(x.decision()==IngestionLedger.Decision.WAIT || y.decision()==IngestionLedger.Decision.WAIT);
                var dispatched=x.decision()==IngestionLedger.Decision.DISPATCH?x:y;
                // Simulate a pod crash with an expired DISPATCHING lease.
                db.update("update ingestion_record set lease_expires_at=now()-interval '1 second' where ingestion_id=?",dispatched.entry().id());
                var replay=ledger.claim(route,source,a,false);
                assertEquals(IngestionLedger.Decision.RECONCILE,replay.decision());
                assertThrows(IllegalStateException.class,()->ledger.accepted(dispatched,88L));
                ledger.handoff(replay,a,new GatewayException(FailureCode.UNKNOWN_DISPATCH));
                assertEquals(IngestionLedger.Decision.ACK,ledger.claim(route,source,b,false).decision());
                assertEquals(2,ledger.receipts(replay.entry().id(),100).size());
                assertArrayEquals(a.value(),db.queryForObject("select failed_payload from ingestion_record where ingestion_id=?",byte[].class,replay.entry().id()));
                db.update("update ingestion_record set next_check_at=now() where ingestion_id=?",replay.entry().id());
                var c1=executor.submit(ledger::claimDue);
                var c2=executor.submit(ledger::claimDue);
                var r1=c1.get(10,TimeUnit.SECONDS);var r2=c2.get(10,TimeUnit.SECONDS);
                assertNotEquals(r1.isPresent(),r2.isPresent());
                var owner=r1.orElseGet(r2::orElseThrow);
                assertFalse(ledger.unresolved(owner,false,"Not indexed"));
                db.update("update ingestion_record set next_check_at=now() where ingestion_id=?",owner.entry().id());
                var second=ledger.claimDue().orElseThrow();
                assertThrows(IllegalStateException.class,()->ledger.accepted(owner,88L));
                ledger.accepted(second,123L);
                assertEquals(IngestionLedger.Status.ACCEPTED,ledger.get(1,owner.entry().id()).orElseThrow().status());
                assertEquals("123",ledger.get(1,owner.entry().id()).orElseThrow().instanceKey());
                assertEquals(IngestionLedger.Decision.ACK,ledger.claim(route,source,b,false).decision());
            }
            var conflict=ledger.claim(route,source,record(2,8,"{\"eventId\":\"E1\",\"amount\":99}"),false);
            assertEquals(IngestionLedger.Decision.ACK,conflict.decision());
            assertEquals(IngestionLedger.Status.SYSTEM_REJECTED,conflict.entry().status());
            assertEquals("EVENT_ID_CONFLICT",conflict.entry().failureCode());
            var missing=ledger.claim(route,source,record(2,9,"{}"),false);
            assertEquals("INVALID_EVENT_ID",missing.entry().failureCode());
            var normal=record(2,10,"{\"eventId\":\"E2\"}");
            var next=ledger.claim(route,source,normal,false);
            ledger.handoff(next,normal,new GatewayException(FailureCode.CAMUNDA_TIMEOUT));
            db.update("update ingestion_record set next_check_at=now(),review_deadline=now() where ingestion_id=?",next.entry().id());
            var lookup=mock(CamundaIngestionLookup.class);
            when(lookup.find(any())).thenReturn(new CamundaIngestionLookup.Result(CamundaIngestionLookup.Kind.UNAVAILABLE,null,"Lookup unavailable"));
            try(var worker=new WorkerResource(new IngestionReconciliation(ledger,lookup,limits))) {
                worker.worker.runOnce();
            }
            assertEquals(IngestionLedger.Status.MANUAL_REVIEW_REQUIRED,ledger.get(1,next.entry().id()).orElseThrow().status());
            assertNotNull(ledger.get(1,next.entry().id()).orElseThrow().manualReviewAt());
            ledger.operator(1,next.entry().id(),null,"Business owner rejected");
            assertEquals(IngestionLedger.Status.OPERATOR_REJECTED,ledger.get(1,next.entry().id()).orElseThrow().status());
            assertThrows(ResponseStatusException.class,()->ledger.operator(1,next.entry().id(),null,"Again"));
            var confirmRecord=record(2,11,"{\"eventId\":\"E3\"}");
            var confirm=ledger.claim(route,source,confirmRecord,false);
            ledger.handoff(confirm,confirmRecord,new GatewayException(FailureCode.CAMUNDA_TIMEOUT));
            db.update("update ingestion_record set next_check_at=now(),review_deadline=now() where ingestion_id=?",confirm.entry().id());
            var due=ledger.claimDue().orElseThrow();
            assertTrue(ledger.unresolved(due,false,"Not indexed"));
            when(lookup.find(any())).thenReturn(new CamundaIngestionLookup.Result(CamundaIngestionLookup.Kind.FOUND,222L,null));
            var api=new IngestionRecoveryApi(new RuntimeProfileResolver(profileStore,new HttpProfiles(db)),policies,limits,ledger,lookup);
            assertThrows(ResponseStatusException.class,()->api.resolve(1,confirm.entry().id(),
                    new IngestionRecoveryApi.Resolution(IngestionRecoveryApi.Action.CONFIRM,"Verified","223")));
            api.resolve(1,confirm.entry().id(),new IngestionRecoveryApi.Resolution(IngestionRecoveryApi.Action.CONFIRM,"Verified","222"));
            assertEquals(IngestionLedger.Status.OPERATOR_CONFIRMED,ledger.get(1,confirm.entry().id()).orElseThrow().status());
            assertEquals("222",ledger.get(1,confirm.entry().id()).orElseThrow().instanceKey());
            profileStore.activate(1,false);
            assertThrows(ResponseStatusException.class,()->policies.put(1,limits.defaults()));
        }
    }
    private record WorkerResource(IngestionReconciliation worker) implements AutoCloseable {
        public void close(){worker.close();}
    }
    private static ConsumerRecord<byte[],byte[]> record(int partition,long offset,String value) {
        return new ConsumerRecord<>("events",partition,offset,null,value.getBytes(StandardCharsets.UTF_8));
    }
}
