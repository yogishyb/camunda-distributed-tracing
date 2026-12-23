package com.yogish.camunda.mailnotification.service;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import com.yogish.camunda.common.worker.DeferredJobException;

/** Process-local circuit for one SMTP account. Access under EmailService's transport lock. */
final class SmtpCircuitBreaker {
    enum State { CLOSED, OPEN, HALF_OPEN }
    private final Clock clock;
    private final int threshold;
    private final Duration window;
    private final Duration connectionCooldown;
    private final Duration authenticationCooldown;
    private final ArrayDeque<Instant> failures = new ArrayDeque<>();
    private volatile State state = State.CLOSED;
    private Instant openUntil = Instant.MIN;

    SmtpCircuitBreaker(Clock clock, int threshold, Duration window,
                       Duration connectionCooldown, Duration authenticationCooldown) {
        if (threshold < 1 || !window.isPositive() || !connectionCooldown.isPositive()
                || !authenticationCooldown.isPositive()) {
            throw new IllegalArgumentException("SMTP circuit configuration must be positive");
        }
        this.clock = clock;
        this.threshold = threshold;
        this.window = window;
        this.connectionCooldown = connectionCooldown;
        this.authenticationCooldown = authenticationCooldown;
    }

    State state() { return state; }

    Duration remaining() {
        Duration remaining = Duration.between(clock.instant(), openUntil);
        // A due probe is scheduled independently; do not immediately churn due jobs.
        return remaining.isPositive() ? remaining : Duration.ofSeconds(1);
    }

    void checkAdmission() {
        if (state != State.CLOSED) throw new DeferredJobException(remaining());
    }

    void authenticationFailed() { open(authenticationCooldown); }

    void connectionFailed() {
        Instant now = clock.instant();
        if (state == State.HALF_OPEN) {
            open(connectionCooldown);
            return;
        }
        Instant cutoff = now.minus(window);
        while (!failures.isEmpty() && !failures.peekFirst().isAfter(cutoff)) {
            failures.removeFirst();
        }
        failures.addLast(now);
        if (failures.size() >= threshold) open(connectionCooldown);
    }

    private void open(Duration cooldown) {
        openUntil = clock.instant().plus(cooldown);
        failures.clear();
        state = State.OPEN;
    }

    boolean startProbeIfDue() {
        if (state != State.OPEN || clock.instant().isBefore(openUntil)) return false;
        state = State.HALF_OPEN;
        return true;
    }

    void probeSucceeded() {
        failures.clear();
        state = State.CLOSED;
    }
}
