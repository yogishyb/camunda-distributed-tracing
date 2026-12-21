package com.yogish.camunda.flowgateway.inbound;

import jakarta.validation.constraints.Size;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

/** Business settings are connection data; platform bounds are application properties. */
record RecoveryPolicy(Mode deduplication, IdSource idSource, @Size(max=512) String idSelector,
                      long initialDelayMs, long maxDelayMs, long reviewAfterMs) {
    enum Mode { RECORD, TOPIC }
    enum IdSource { KAFKA_KEY, HEADER, JSON_POINTER }
}

@Component
class RecoveryLimits {
    final long minDelay, maxDelay, defaultInitial, defaultMax, defaultReview, maxReview;
    final long dispatchLease, dispatchTimeout, reconciliationLease, searchTimeout;
    final int workers;
    RecoveryLimits(
            @Value("${inbound.recovery.min-delay-ms:1000}") long minDelay,
            @Value("${inbound.recovery.max-delay-ms:60000}") long maxDelay,
            @Value("${inbound.recovery.default-initial-delay-ms:5000}") long defaultInitial,
            @Value("${inbound.recovery.default-max-delay-ms:60000}") long defaultMax,
            @Value("${inbound.recovery.default-review-after-ms:300000}") long defaultReview,
            @Value("${inbound.recovery.max-review-after-ms:300000}") long maxReview,
            @Value("${inbound.recovery.dispatch-lease-ms:120000}") long dispatchLease,
            @Value("${inbound.recovery.dispatch-timeout-ms:30000}") long dispatchTimeout,
            @Value("${inbound.recovery.reconciliation-lease-ms:30000}") long reconciliationLease,
            @Value("${inbound.recovery.search-timeout-ms:3000}") long searchTimeout,
            @Value("${inbound.recovery.workers:3}") int workers) {
        this.minDelay=minDelay; this.maxDelay=maxDelay; this.defaultInitial=defaultInitial;
        this.defaultMax=defaultMax; this.defaultReview=defaultReview; this.maxReview=maxReview;
        this.dispatchLease=dispatchLease; this.dispatchTimeout=dispatchTimeout; this.reconciliationLease=reconciliationLease;
        this.searchTimeout=searchTimeout; this.workers=workers;
        if (minDelay<1 || maxDelay<minDelay || maxReview<maxDelay || maxReview>86400000
                || searchTimeout<1 || reconciliationLease<=searchTimeout || dispatchTimeout<1 || dispatchLease<=dispatchTimeout || dispatchLease<=searchTimeout
                || workers<1 || workers>32) throw new IllegalArgumentException("Invalid recovery platform limits");
        validate(defaults());
    }

    RecoveryPolicy defaults() {
        return new RecoveryPolicy(RecoveryPolicy.Mode.RECORD, null, null, defaultInitial, defaultMax, defaultReview);
    }

    void validate(RecoveryPolicy p) {
        if (p == null || p.deduplication()==null || p.initialDelayMs()<minDelay || p.initialDelayMs()>maxDelay
                || p.maxDelayMs()<p.initialDelayMs() || p.maxDelayMs()>maxDelay
                || p.reviewAfterMs()<p.maxDelayMs() || p.reviewAfterMs()>maxReview)
            throw invalid("Recovery delays are outside platform limits");
        if (p.deduplication()==RecoveryPolicy.Mode.RECORD) {
            if (p.idSource()!=null || p.idSelector()!=null) throw invalid("Record mode does not accept an event ID selector");
        } else if (p.idSource()==null) throw invalid("Topic mode requires a stable business event ID source");
        else if (p.idSource()==RecoveryPolicy.IdSource.KAFKA_KEY) {
            if (p.idSelector()!=null) throw invalid("Kafka key mode does not accept a selector");
        } else if (p.idSelector()==null || p.idSelector().isBlank() || p.idSelector().length()>512)
            throw invalid("Specify an event ID header or JSON pointer");
        else if (p.idSource()==RecoveryPolicy.IdSource.JSON_POINTER) {
            if (!p.idSelector().startsWith("/") || p.idSelector().matches(".*~(?![01]).*"))
                throw invalid("Expected an RFC 6901 JSON pointer");
        }
    }

    private static ResponseStatusException invalid(String message) {
        return new ResponseStatusException(HttpStatus.BAD_REQUEST, message);
    }
}
