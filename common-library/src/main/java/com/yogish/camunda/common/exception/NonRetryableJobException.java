package com.yogish.camunda.common.exception;

/** A permanent job failure. The message must be safe to expose in Operate. */
public class NonRetryableJobException extends RuntimeException {
    public NonRetryableJobException(String message) {
        super(message);
    }
}
