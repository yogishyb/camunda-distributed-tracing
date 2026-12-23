package com.yogish.camunda.common.worker;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.yogish.camunda.common.exception.NonRetryableJobException;
import com.yogish.camunda.common.tracing.WorkflowTracing;
import io.camunda.client.CamundaClient;
import io.camunda.client.api.command.InternalClientException;
import io.camunda.client.api.response.ActivatedJob;
import io.camunda.client.api.worker.JobClient;
import io.camunda.client.api.worker.JobHandler;
import io.camunda.client.api.worker.JobWorker;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.context.Scope;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.time.Duration;
import java.util.Map;
import lombok.extern.slf4j.Slf4j;
import org.springframework.util.Assert;

@Slf4j
public abstract class AbstractJobHandler<I, O> implements JobHandler {
    private final CamundaClient client;
    private final String jobType;
    private final WorkflowTracing tracing;
    private static final ObjectMapper MAPPER = new ObjectMapper().findAndRegisterModules();
    private final Class<I> inputType;
    private JobWorker worker;
    private boolean shuttingDown;

    protected AbstractJobHandler(CamundaClient client, String jobType, WorkflowTracing tracing, Class<I> inputType) {
        this.inputType = inputType;
        Assert.hasText(jobType, "Worker job type is required");
        this.client = client;
        this.jobType = jobType;
        this.tracing = tracing;
    }

    @PostConstruct
    public final synchronized void registerWorker() {
        if (!shuttingDown && worker == null) {
            worker = client.newWorker().jobType(jobType).handler(this).open();
            log.info("Registered worker for job type {}", jobType);
        }
    }

    @PreDestroy
    public final synchronized void closeWorker() {
        shuttingDown = true;
        pauseWorker();
    }

    /** Stop only this registration; a lifecycle controller may later register it again. */
    protected final synchronized void pauseWorker() {
        if (worker != null) {
            worker.close();
            worker = null;
            log.info("Closed worker for job type {}", jobType);
        }
    }

    @Override
    public final void handle(JobClient client, ActivatedJob job) {
        log.info("Received job {} of type {}", job.getKey(), jobType);
        JobVariables variables;
        try {
            variables = job.getVariablesAsType(JobVariables.class);
        } catch (InternalClientException malformed) {
            // Never echo a deserialization exception containing raw business values.
            variables = null;
        }
        Span span = tracing.startSpan("camunda.job." + jobType, SpanKind.CONSUMER,
                tracing.extractWorkflowContext(variables == null ? null : variables.workflowContext()));
        if (variables != null && variables.workflowContext() != null
                && variables.workflowContext().inboundProfile() != null) {
            span.setAttribute("inbound.profile", variables.workflowContext().inboundProfile().name());
        }
        span.setAttribute("camunda.job.type", jobType);
        span.setAttribute("camunda.job.key", Long.toString(job.getKey()));
        span.setAttribute("camunda.process.instance.key", Long.toString(job.getProcessInstanceKey()));
        span.setAttribute("camunda.element.instance.key", Long.toString(job.getElementInstanceKey()));
        span.setAttribute("camunda.job.retries", job.getRetries());

        try (Scope scope = span.makeCurrent()) {
            executeJob(client, job, span, variables);
        } catch (RuntimeException | Error failure) {
            WorkflowTracing.recordFailure(span, failure);
            throw failure;
        } finally {
            span.end();
        }
    }

    /** Workers may opt into a different input contract while keeping completion and tracing shared. */
    protected I readInput(ActivatedJob job, JobVariables variables, WorkerContext context) {
        if (variables == null || variables.workerConfig() == null || !variables.workerConfig().isObject()) {
            throw new NonRetryableJobException("Missing workerConfig mapping");
        }
        try {
            return MAPPER.treeToValue(variables.workerConfig(), inputType);
        } catch (JsonProcessingException invalidInput) {
            log.warn("Invalid worker configuration for job {} of type {}", job.getKey(), jobType);
            throw new NonRetryableJobException("Invalid workerConfig mapping");
        }
    }

    private void executeJob(JobClient client, ActivatedJob job, Span span, JobVariables variables) {
        WorkerResult<O> output;
        try {
            Map<String, String> headers = job.getCustomHeaders();
            String name = WorkerOutputResolver.resolve(headers.get("workerOutputKeyName"), jobType, job.getElementId());
            WorkerContext context = new WorkerContext(job.getTenantId(), job.getProcessInstanceKey(), headers);
            I workerConfig = readInput(job, variables, context);



            O result = doWork(workerConfig, context);

            output = new WorkerResult<>(Map.of(name, result));

        } catch (DeferredJobException deferred) {
            // No business execution was attempted. Preserve the existing retry budget.
            int retries = Math.max(0, job.getRetries());
            Duration backoff = deferred.backoff();
            span.setAttribute("camunda.job.retries.remaining", retries);
            client.newFailCommand(job.getKey())
                    .retries(retries)
                    .retryBackoff(backoff)
                    .errorMessage(WorkerRetry.describe(jobType, deferred, backoff, retries))
                    .send().join();
            span.setAttribute("camunda.job.outcome", "deferred");
            return;
        } catch (NonRetryableJobException failure) {
            WorkflowTracing.recordFailure(span, failure);
            span.setAttribute("camunda.job.retries.remaining", 0);
            log.warn("Job {} of type {} rejected ({})", job.getKey(), jobType, failure.getClass().getSimpleName());
            client.newFailCommand(job.getKey())
                    .retries(0)
                    .errorMessage(failure.getMessage())
                    .send().join();
            span.setAttribute("camunda.job.outcome", "failed");
            return;
        } catch (Exception failure) {
            int retries = Math.max(0, job.getRetries() - 1);
            WorkflowTracing.recordFailure(span, failure);
            span.setAttribute("camunda.job.retries.remaining", retries);
            log.warn("Job {} of type {} failed ({})", job.getKey(), jobType, failure.getClass().getSimpleName());
            Duration backoff = retryBackoff(failure);
            client.newFailCommand(job.getKey())
                    .retries(retries)
                    .retryBackoff(backoff)
                    .errorMessage(WorkerRetry.describe(jobType, failure, backoff, retries))
                    .send().join();
            span.setAttribute("camunda.job.outcome", "failed");
            return;
        }
        client.newCompleteCommand(job.getKey()).variables(output).send().join();
        span.setAttribute("camunda.job.outcome", "completed");
        log.info("Completed job {} of type {}", job.getKey(), jobType);
    }

    protected Duration retryBackoff(Exception failure) {
        return Duration.ofSeconds(5);
    }

    protected final WorkflowTracing tracing() {
        return tracing;
    }

    protected abstract O doWork(I input, WorkerContext context) throws Exception;
}
