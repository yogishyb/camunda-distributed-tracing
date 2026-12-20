package com.yogish.camunda.common.worker;

import java.util.Map;

/** Task-local workerResult. A BPMN output mapping persists its named entry. */
public record WorkerResult<O>(Map<String, O> workerResult) {}
