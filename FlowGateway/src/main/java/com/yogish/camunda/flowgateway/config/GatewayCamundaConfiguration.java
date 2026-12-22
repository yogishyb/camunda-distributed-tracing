package com.yogish.camunda.flowgateway.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.yogish.camunda.common.config.OpenTelemetryConfiguration;
import io.camunda.client.CamundaClient;
import io.camunda.client.impl.CamundaObjectMapper;
import java.net.URI;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;

/** Gateway owns command retry decisions; do not enable the SDK's default gRPC retry service policy. */
@Configuration(proxyBeanMethods=false)
@Import(OpenTelemetryConfiguration.class)
public class GatewayCamundaConfiguration {
    @Bean(destroyMethod="close")
    CamundaClient camundaClient(@Value("${camunda.client.grpc-address}") URI grpc,
                                @Value("${camunda.client.rest-address}") URI rest) {
        return CamundaClient.newClientBuilder()
                .applyEnvironmentVariableOverrides(false)
                .withJsonMapper(new CamundaObjectMapper(new ObjectMapper().registerModule(new JavaTimeModule())))
                .grpcAddress(grpc).restAddress(rest)
                .preferRestOverGrpc(false)
                .useDefaultRetryPolicy(false)
                .build();
    }
}
