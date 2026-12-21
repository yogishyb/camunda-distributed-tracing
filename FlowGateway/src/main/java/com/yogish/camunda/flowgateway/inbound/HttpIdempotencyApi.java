package com.yogish.camunda.flowgateway.inbound;

import org.springframework.web.bind.annotation.*;

/** Local runtime inspection; the key itself is never included in the response. */
@RestController
@RequestMapping("/api/inbound/http/{profileId}/idempotency")
class HttpIdempotencyApi {
    private final HttpIdempotency operations;
    HttpIdempotencyApi(HttpIdempotency operations) { this.operations=operations; }

    @GetMapping
    HttpIdempotency.OperationStatus status(@PathVariable long profileId,@RequestParam String action,
                                          @RequestHeader("Idempotency-Key") String key) {
        return operations.status(profileId,action,key);
    }
}
