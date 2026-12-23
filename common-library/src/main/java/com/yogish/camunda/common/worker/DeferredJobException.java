package com.yogish.camunda.common.worker;

import java.time.Duration;

/** Only for a job known not to have attempted its business side effect. */
public final class DeferredJobException extends RuntimeException {
    private final Duration backoff;

    public DeferredJobException(Duration backoff) {
        super("Job deferred before execution");
        if (!backoff.isPositive()) throw new IllegalArgumentException("Deferral must be positive");
        this.backoff = backoff;
    }

    public Duration backoff() {
        return backoff;
    }
}
