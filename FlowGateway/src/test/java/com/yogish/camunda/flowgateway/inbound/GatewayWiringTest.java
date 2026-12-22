package com.yogish.camunda.flowgateway.inbound;

import com.yogish.camunda.flowgateway.FlowGatewayApplication;
import io.camunda.client.CamundaClient;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.Test;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.jdbc.core.JdbcTemplate;
import static org.junit.jupiter.api.Assertions.*;

class GatewayWiringTest {
    @Test void gatewayStartsWithRecoveryBeansAndMigration() throws Exception {
        try (var pg=EmbeddedPostgres.builder().setServerConfig("unix_socket_directories","").start();
             var context=new SpringApplicationBuilder(FlowGatewayApplication.class)
                     .run("--spring.config.location=optional:classpath:/gateway-wiring-test.yml","--spring.application.name=flow-gateway","--spring.cloud.config.enabled=false","--spring.cloud.config.import-check.enabled=false",
                             "--server.port=0","--spring.datasource.url="+pg.getJdbcUrl("postgres","postgres"),
                             "--spring.datasource.username=postgres","--spring.datasource.password=",
                             "--camunda.client.grpc-address=http://127.0.0.1:26500",
                             "--camunda.client.rest-address=http://127.0.0.1:8088",
                             "--observability.tracing.otlp-endpoint=http://127.0.0.1:4318/v1/traces",
                             "--inbound.clusters.local=127.0.0.1:9092")) {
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
