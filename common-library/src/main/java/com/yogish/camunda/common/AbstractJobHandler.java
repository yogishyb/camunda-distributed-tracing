package com.yogish.camunda.common;

import io.camunda.client.CamundaClient;
import io.camunda.client.api.response.ActivatedJob;
import io.camunda.client.api.worker.JobClient;
import io.camunda.client.api.worker.JobHandler;
import io.camunda.client.api.worker.JobWorker;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.time.Duration;
import java.util.Map;

import lombok.extern.slf4j.Slf4j;
import org.springframework.util.Assert;



@Slf4j
public abstract class AbstractJobHandler implements JobHandler {
    private final CamundaClient client;
    private final String jobType;
    private JobWorker worker;

    protected AbstractJobHandler(CamundaClient client, String jobType) {
        Assert.hasText(jobType, "Worker job type is required");
        this.client = client;
        this.jobType = jobType;
    }

    @PostConstruct
    public final synchronized void registerWorker() {
        if (worker == null) {
            worker = client.newWorker().jobType(jobType).handler(this).open();
            log.info("Registered worker for job type {}", jobType);
        }
    }

    @PreDestroy
    public final synchronized void closeWorker() {
        if (worker != null) {
            worker.close();
            worker = null;
            log.info("Closed worker for job type {}", jobType);
        }
    }

    @Override
    public final void handle(JobClient client, ActivatedJob job) {
        Map<String, Object> output;
        try {
            output = doWork(job);
        } catch (NonRetryableJobException failure) {
            log.warn("Job {} of type {} rejected: {}", job.getKey(), jobType, failure.getMessage());
            client.newFailCommand(job.getKey())
                    .retries(0)
                    .errorMessage(failure.getMessage())
                    .send().join();
            return;
        } catch (Exception failure) {
            log.warn("Job {} of type {} failed", job.getKey(), jobType, failure);
            client.newFailCommand(job.getKey())
                    .retries(Math.max(0, job.getRetries() - 1))
                    .retryBackoff(Duration.ofSeconds(5))
                    .errorMessage(jobType + " failed: " + failure.getClass().getSimpleName())
                    .send().join();
            return;
        }
        client.newCompleteCommand(job.getKey()).variables(output).send().join();
    }

    protected abstract Map<String, Object> doWork(ActivatedJob job) throws Exception;
}
