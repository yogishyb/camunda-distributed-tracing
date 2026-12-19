package com.yogish.camunda.common;

import io.camunda.client.CamundaClient;
import java.net.URI;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
public class CamundaConfiguration {
    @Bean(destroyMethod = "close")
    public CamundaClient camundaClient(
            @Value("${camunda.client.grpc-address:http://localhost:26500}") URI grpc,
            @Value("${camunda.client.rest-address:http://localhost:8088}") URI rest) {
        return CamundaClient.newClientBuilder()
                .grpcAddress(grpc).restAddress(rest)
                .preferRestOverGrpc(false).build();
    }
}
