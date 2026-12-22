package com.yogish.camunda.common.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import io.camunda.client.CamundaClient;
import io.camunda.client.impl.CamundaObjectMapper;
import java.net.URI;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;

@Slf4j
@Configuration(proxyBeanMethods = false)
@Import(OpenTelemetryConfiguration.class)
public class CamundaConfiguration {
    @Bean(destroyMethod = "close")
    public CamundaClient camundaClient(
            @Value("${camunda.client.grpc-address}") URI grpc,
            @Value("${camunda.client.rest-address}") URI rest,
            @Value("${camunda.client.execution-threads:1}") int executionThreads,
            @Value("${camunda.client.worker.defaults.max-jobs-active:32}") int maxJobsActive) {
        if (executionThreads < 1 || maxJobsActive < executionThreads) {
            throw new IllegalArgumentException("Camunda worker execution-threads must be positive and no greater than max-jobs-active");
        }
        log.info("Creating Camunda Client with job worker executionThreads={} maxJobsActive={}",
                executionThreads, maxJobsActive);
        return CamundaClient.newClientBuilder()
                .withJsonMapper(new CamundaObjectMapper(new ObjectMapper().registerModule(new JavaTimeModule())))
                .grpcAddress(grpc).restAddress(rest)
                .preferRestOverGrpc(false)
                .numJobWorkerExecutionThreads(executionThreads)
                .defaultJobWorkerMaxJobsActive(maxJobsActive)
                .build();
    }
}
