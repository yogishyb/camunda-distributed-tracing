package com.yogish.camunda.common.worker;

import java.time.DateTimeException;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.regex.Pattern;

/** Diagnostic metadata on the existing Zeebe fail command. Only Zeebe schedules retries. */
public record WorkerRetry(String failure, long backoffMs, Instant estimatedRetryFrom) {
    private static final Pattern FORMAT = Pattern.compile(
            "([A-Za-z_$][A-Za-z0-9_$]{0,127}) \\[flow-v1 backoff=(\\d{1,16})ms estimatedRetryFrom=([0-9T:.Z-]{20,30})\\]");

    public static String describe(String jobType, Exception failure, Duration backoff, int retries) {
        String reason = jobType + " failed: " + failure.getClass().getSimpleName();
        if (retries <= 0) return reason;
        return reason + " [flow-v1 backoff=" + backoff.toMillis() + "ms estimatedRetryFrom="
                + Instant.now().plus(backoff) + "]";
    }

    public static Optional<WorkerRetry> parse(String jobType, String message) {
        String prefix = jobType + " failed: ";
        if (message == null || !message.startsWith(prefix)) return Optional.empty();
        var match = FORMAT.matcher(message.substring(prefix.length()));
        if (!match.matches()) return Optional.empty();
        try {
            return Optional.of(new WorkerRetry(match.group(1), Long.parseLong(match.group(2)),
                    Instant.parse(match.group(3))));
        } catch (DateTimeException | NumberFormatException invalid) {
            return Optional.empty();
        }
    }
}
