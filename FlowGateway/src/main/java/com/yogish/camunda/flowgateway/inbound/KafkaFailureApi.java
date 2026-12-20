package com.yogish.camunda.flowgateway.inbound;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import java.util.List;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

/** Runtime read and explicit discard API for a future Gateway console. The design-time UI is unchanged. */
@RestController
@RequestMapping("/api/inbound/profiles/{profileId}/failures")
class KafkaFailureApi {
    record Page(List<KafkaDeadLetterStore.Failure> failures, String next) {}
    record Discard(@NotBlank @Size(max=500) String reason) {}

    private final RuntimeProfileResolver resolver;
    private final KafkaDeadLetterStore failures;

    KafkaFailureApi(RuntimeProfileResolver resolver, KafkaDeadLetterStore failures) {
        this.resolver = resolver;
        this.failures = failures;
    }

    @GetMapping
    Page page(@PathVariable long profileId, @RequestParam(required=false) String before,
              @RequestParam(defaultValue="25") int limit) {
        checkProfile(profileId);
        long cursor;
        try {
            cursor = before == null ? Long.MAX_VALUE : Long.parseLong(before);
            if (cursor <= 0 || limit < 1 || limit > 100) throw new NumberFormatException();
        } catch (NumberFormatException invalid) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid failure cursor or limit");
        }
        var rows = failures.page(profileId, cursor, limit + 1);
        return new Page(List.copyOf(rows.subList(0, Math.min(rows.size(), limit))),
                rows.size() > limit ? rows.get(limit - 1).id() : null);
    }

    @GetMapping("/{id}")
    KafkaDeadLetterStore.Failure detail(@PathVariable long profileId, @PathVariable long id) {
        checkProfile(profileId);
        return failures.get(profileId, id)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Failure not found"));
    }

    /** Marks a record for skipping at its next Kafka delivery; never commits an offset directly. */
    @PostMapping("/{id}/discard")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    void discard(@PathVariable long profileId, @PathVariable long id, @Valid @RequestBody Discard request) {
        var failure = detail(profileId, id);
        if (failure.state() != KafkaDeadLetterStore.State.RETRY_PENDING
                || !failures.discard(profileId, id, request.reason().strip()))
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Only pending failures can be discarded");
    }

    private void checkProfile(long id) {
        if (id <= 0) throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Profile missing");
        resolver.find(new RuntimeProfile.Ref(RuntimeProfile.Transport.KAFKA, id));
    }
}
