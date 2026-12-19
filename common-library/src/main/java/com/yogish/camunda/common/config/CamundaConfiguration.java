package com.yogish.camunda.common.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import io.camunda.client.CamundaClient;
import io.camunda.client.impl.CamundaObjectMapper;
import java.net.URI;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;

@Configuration(proxyBeanMethods = false)
@Import(OpenTelemetryConfiguration.class)
public class CamundaConfiguration {
    @Bean(destroyMethod = "close")
    public CamundaClient camundaClient(
            @Value("${camunda.client.grpc-address}") URI grpc,
            @Value("${camunda.client.rest-address}") URI rest) {
        return CamundaClient.newClientBuilder()
                .withJsonMapper(new CamundaObjectMapper(new ObjectMapper().registerModule(new JavaTimeModule())))
                .grpcAddress(grpc).restAddress(rest)
                .preferRestOverGrpc(false).build();
    }
}
