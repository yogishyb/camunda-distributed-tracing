package com.yogish.camunda.flowgateway.inbound;

import com.yogish.camunda.flowgateway.FlowGatewayApplication;
import io.camunda.client.CamundaClient;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.Test;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.jdbc.core.JdbcTemplate;
import static org.junit.jupiter.api.Assertions.*;

class GatewayWiringTest {
    @Test void gatewayStartsWithLocalConfigurationAndRecoveryBeans() throws Exception {
        try (var pg=EmbeddedPostgres.builder().setServerConfig("unix_socket_directories","").start();
             var context=new SpringApplicationBuilder(FlowGatewayApplication.class)
                     .run("--server.port=0","--spring.datasource.url="+pg.getJdbcUrl("postgres","postgres"),
                             "--spring.datasource.username=postgres","--spring.datasource.password=")) {
            assertEquals("flow-gateway",context.getEnvironment().getProperty("spring.application.name"));
            assertTrue(context.getEnvironment().matchesProfiles("local"));
            assertEquals(3,context.getEnvironment().getRequiredProperty("inbound.recovery.workers",Integer.class));
            assertNotNull(context.getEnvironment().getProperty("camunda.client.grpc-address"));
            assertNotNull(context.getEnvironment().getProperty("inbound.clusters.local"));
            assertNotNull(context.getBean(IngestionLedger.class));
            assertNotNull(context.getBean(IngestionReconciliation.class));
            assertNotNull(context.getBean(IngestionRecoveryApi.class));
            assertEquals(1,context.getBeansOfType(CamundaClient.class).size());
            assertNotNull(context.getBean(HttpIdempotency.class));
            assertNotNull(context.getBean(GatewayMetrics.class));
            assertNotNull(context.getBean(BacklogMetrics.class));
            assertEquals(7,context.getBean(JdbcTemplate.class).queryForObject(
                    "select count(*) from flyway_schema_history where success and version is not null",Integer.class));
        }
    }
}
