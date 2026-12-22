package com.yogish.camunda.flowgateway.inbound;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.yogish.camunda.flowgateway.error.*;
import com.yogish.camunda.flowgateway.workflow.WorkflowEngine.*;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.*;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.web.server.ResponseStatusException;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class HttpIdempotencyIntegrationTest {
    @Test void acceptedReplayConcurrentClaimAndUnknownReconciliation() throws Exception {
        try(var pg=EmbeddedPostgres.builder().setServerConfig("unix_socket_directories","").start()) {
            var ds=pg.getPostgresDatabase();
            Flyway.configure().dataSource(ds).load().migrate();
            var db=new JdbcTemplate(ds);
            var store=new ProfileStore(db);
            store.add(new Definition("EVENT",1,"",new ObjectMapper().readTree("{}")));
            var http=new HttpProfiles(db);
            http.add(new HttpProfiles.Create("direct",HttpProfiles.Mode.DIRECT,1,"flow",2));
            http.add(new HttpProfiles.Create("callback",HttpProfiles.Mode.CALLBACK,1,null,null));
            http.activate(1,true);http.activate(2,true);
            var direct=RuntimeProfileResolver.toRuntime(http.get(1));
            var callback=RuntimeProfileResolver.toRuntime(http.get(2));
            var limits=new RecoveryLimits(10,1000,10,100,5000,5000,120000,30000,30000,3000,3);
            var dispatcher=mock(RuntimeDispatcher.class);
            var lookup=mock(CamundaIngestionLookup.class);
            var meter=new SimpleMeterRegistry();
            var service=new HttpIdempotency(db,new DataSourceTransactionManager(ds),limits,dispatcher,lookup,new GatewayMetrics(meter));
            var envelope=InboundEnvelope.http(null,"{\"value\":1}",Map.of());

            // Concurrent requests for the same key across instances cannot send twice.
            var entered=new CountDownLatch(1);var release=new CountDownLatch(1);
            when(dispatcher.start(eq(direct),any(),anyString(), eq(false))).thenAnswer(invocation->{
                entered.countDown();
                assertTrue(release.await(5,TimeUnit.SECONDS));
                return new StartResult(123,"flow",2);
            });
            try(var pool=Executors.newSingleThreadExecutor()) {
                var first=pool.submit(()->service.start(direct,envelope,"key"));
                try {
                    assertTrue(entered.await(5,TimeUnit.SECONDS));
                    assertEquals(409,assertThrows(ResponseStatusException.class,()->service.start(direct,envelope,"key")).getStatusCode().value());
                } finally { release.countDown(); }
                assertEquals(123,first.get(10,TimeUnit.SECONDS).instanceKey());
            }
            assertEquals(123,service.start(direct,InboundEnvelope.http(null,"{\"value\":1}",Map.of()),"key").instanceKey());
            assertEquals(409,assertThrows(ResponseStatusException.class,()->service.start(direct,InboundEnvelope.http(null,"different",Map.of()),"key")).getStatusCode().value());
            verify(dispatcher,times(1)).start(eq(direct),any(),anyString(), eq(false));

            // Camunda accepts but acknowledgement disappears; lookup is the only recovery command.
            String unknownId=IngestionIdentity.hash("HTTP_DIRECT","1","unknown");
            when(dispatcher.start(eq(direct),any(),eq(unknownId), eq(false))).thenThrow(new GatewayException(FailureCode.CAMUNDA_TIMEOUT));
            assertThrows(GatewayException.class,()->service.start(direct,envelope,"unknown"));
            db.update("update http_ingestion_operation set next_check_at=now() where operation_id=?",unknownId);
            when(lookup.find(unknownId,"flow",2)).thenReturn(new CamundaIngestionLookup.Result(CamundaIngestionLookup.Kind.FOUND,456L,null,2));
            service.reconcile();
            assertEquals(456,service.start(direct,envelope,"unknown").instanceKey());
            verify(dispatcher,times(1)).start(eq(direct),any(),eq(unknownId), eq(false));
            assertEquals(2L,db.queryForObject("select count(*) from connection_profile_instance where profile_type='HTTP'",Long.class));

            // A publish acknowledgement cannot be inferred from indexed instances.
            when(dispatcher.publish(eq(callback),any(),eq("correlation"),eq(Duration.ofSeconds(10))))
                    .thenThrow(new GatewayException(FailureCode.CAMUNDA_TIMEOUT));
            assertThrows(GatewayException.class,()->service.publish(callback,envelope,"publish","correlation",Duration.ofSeconds(10)));
            assertThrows(ResponseStatusException.class,()->service.publish(callback,envelope,"publish","correlation",Duration.ofSeconds(10)));
            verify(dispatcher,times(1)).publish(eq(callback),any(),eq("correlation"),eq(Duration.ofSeconds(10)));
            assertEquals("MANUAL_REVIEW",service.status(2,"PUBLISH","publish").status());
            assertEquals("456",service.status(1,"DIRECT","unknown").resultKey());
            assertEquals(1.0,meter.get("flow.gateway.reconciliation.lookup").tags("path","http","outcome","found").counter().count());
        }
    }
}
