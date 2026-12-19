package com.yogish.camunda.common;

import io.camunda.client.CamundaClient;
import java.net.URI;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Slf4j
@Configuration(proxyBeanMethods = false)
public class CamundaConfiguration {
    @Bean(destroyMethod = "close")
    public CamundaClient camundaClient(
            @Value("${camunda.client.grpc-address}") URI grpc,
            @Value("${camunda.client.rest-address}") URI rest) {

        log.info("Creating Camunda Client");
        return CamundaClient.newClientBuilder()
                .grpcAddress(grpc).restAddress(rest)
                .preferRestOverGrpc(false).build();
    }
}
