package com.yogish.camunda.flowgateway.error;

/** Stable, payload-free failure categories for HTTP and the durable Kafka failure queue. */
public enum FailureCode {
    EMPTY_PAYLOAD("Kafka record has an empty payload", false, false, 400),
    INVALID_EVENT_ID("Required stable business event identifier is missing or invalid", false, false, 400),
    EVENT_ID_CONFLICT("Business event identifier was reused with different payload bytes", false, false, 409),
    LEGACY_OUTCOME_UNKNOWN("Legacy pending record has no reliable ingestion identifier", true, true, 503),
    UNKNOWN_DISPATCH("Prior workflow dispatch has no confirmed result", true, true, 503),
    NULL_PAYLOAD("Kafka record has no payload", false, false, 400),
    INVALID_UTF8("Payload is not valid UTF-8", false, false, 400),
    PAYLOAD_TOO_LARGE("Payload exceeds 256 KiB", false, false, 413),
    INVALID_REQUEST("Invalid request", false, false, 400),
    PROFILE_UNAVAILABLE("Connection profile is not available or active", true, false, 503),
    PROFILE_SOURCE_CHANGED("Connection source changed; listener must reconcile", true, false, 503),
    CAMUNDA_UNAVAILABLE("Camunda is unavailable", true, true, 503),
    CAMUNDA_TIMEOUT("Camunda command timed out; acceptance may be unknown", true, true, 504),
    CAMUNDA_REJECTED("Camunda rejected the workflow command; check the deployment or configuration", true, false, 502),
    CAMUNDA_OUTCOME_UNKNOWN("Camunda command outcome is unknown", true, true, 502),
    DATABASE_UNAVAILABLE("Gateway database is unavailable", true, false, 503),
    INTERNAL_ERROR("Gateway could not complete the operation", true, true, 500);

    private final String message;
    private final boolean retryable;
    private final boolean outcomeUnknown;
    private final int httpStatus;

    FailureCode(String message, boolean retryable, boolean outcomeUnknown, int httpStatus) {
        this.message = message;
        this.retryable = retryable;
        this.outcomeUnknown = outcomeUnknown;
        this.httpStatus = httpStatus;
    }

    public String message() { return message; }
    public boolean retryable() { return retryable; }
    public boolean outcomeUnknown() { return outcomeUnknown; }
    public int httpStatus() { return httpStatus; }
}
