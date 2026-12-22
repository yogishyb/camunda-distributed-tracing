package com.yogish.camunda.flowgateway.inbound;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import java.time.OffsetDateTime;
import java.util.List;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

/** Runtime inspection and policy APIs; no source bytes, raw event IDs or lease tokens are exposed. */
@RestController
@RequestMapping("/api/inbound/profiles/{profileId}")
class IngestionRecoveryApi {
    record Page(List<IngestionLedger.Entry> records,String next) {}
    record Summary(long total,long failed,long accepted,long pending,long manualReview) {}
    record Details(IngestionLedger.Entry ingestion,List<IngestionLedger.Receipt> receipts) {}
    enum Action { CONFIRM, REJECT }
    record Resolution(@NotNull Action action, @NotBlank @Size(max=500) String reason, String processInstanceKey) {}
    private final RuntimeProfileResolver resolver;
    private final RecoveryPolicyStore policies;
    private final RecoveryLimits limits;
    private final IngestionLedger ledger;
    private final CamundaIngestionLookup lookup;
    IngestionRecoveryApi(RuntimeProfileResolver resolver,RecoveryPolicyStore policies,RecoveryLimits limits,
                         IngestionLedger ledger,CamundaIngestionLookup lookup) {
        this.resolver=resolver;this.policies=policies;this.limits=limits;this.ledger=ledger;this.lookup=lookup;
    }
    private void check(long id) { resolver.find(new RuntimeProfile.Ref(RuntimeProfile.Transport.KAFKA,id)); }
    @GetMapping("/recovery-policy")
    RecoveryPolicy policy(@PathVariable long profileId) { check(profileId); return policies.get(profileId); }
    record Bounds(long minDelayMs,long maxDelayMs,long maxReviewAfterMs,RecoveryPolicy defaults) {}
    @GetMapping("/recovery-policy/limits")
    Bounds bounds(@PathVariable long profileId) {
        check(profileId); return new Bounds(limits.minDelay,limits.maxDelay,limits.maxReview,limits.defaults());
    }
    @PutMapping("/recovery-policy")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    void policy(@PathVariable long profileId,@Valid @RequestBody RecoveryPolicy p) { policies.put(profileId,p); }
    @GetMapping("/ingestions")
    Page list(@PathVariable long profileId,@RequestParam(defaultValue="false") boolean failuresOnly,
              @RequestParam(required=false) IngestionLedger.Status status,
              @RequestParam(required=false) String q,
              @RequestParam(required=false) String before,@RequestParam(defaultValue="25") int limit) {
        check(profileId);
        OffsetDateTime time=OffsetDateTime.parse("9999-12-31T23:59:59Z");String id="f".repeat(64);
        try {
            if(limit<1||limit>100)throw new IllegalArgumentException();
            if(q!=null&&q.length()>100)throw new IllegalArgumentException();
            if(before!=null) {
                var parts=before.split("\\|",-1);
                if(parts.length!=2||!parts[1].matches("[0-9a-f]{64}"))throw new IllegalArgumentException();
                time=OffsetDateTime.parse(parts[0]);id=parts[1];
            }
        } catch(RuntimeException invalid) { throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"Invalid ingestion cursor or limit"); }
        var query=q==null||q.isBlank()?null:q.strip();
        var rows=ledger.list(profileId,failuresOnly,status,query,time,id,limit+1);
        String next=rows.size()>limit?rows.get(limit-1).createdAt()+"|"+rows.get(limit-1).id():null;
        return new Page(List.copyOf(rows.subList(0,Math.min(limit,rows.size()))),next);
    }
    @GetMapping("/ingestions/summary")
    Summary summary(@PathVariable long profileId) {
        check(profileId);
        var counts=ledger.summary(profileId);
        return new Summary(counts.total(),counts.failed(),counts.accepted(),counts.pending(),counts.manualReview());
    }
    @GetMapping("/ingestions/{id}")
    Details detail(@PathVariable long profileId,@PathVariable String id) {
        check(profileId);
        var e=ledger.get(profileId,id).orElseThrow(()->new ResponseStatusException(HttpStatus.NOT_FOUND,"Ingestion not found"));
        return new Details(e,ledger.receipts(id,100));
    }
    @PostMapping("/ingestions/{id}/resolve")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    void resolve(@PathVariable long profileId,@PathVariable String id,@Valid @RequestBody Resolution r) {
        var e=detail(profileId,id).ingestion();
        if(e.status()!=IngestionLedger.Status.MANUAL_REVIEW_REQUIRED
                && !(e.status()==IngestionLedger.Status.RETRY_PENDING && r.action()==Action.REJECT))
            throw new ResponseStatusException(HttpStatus.CONFLICT,"Only manual-review or definitively rejected pending entries can be resolved");
        Long key=null;
        if(r.action()==null || (r.action()==Action.CONFIRM)!=(r.processInstanceKey()!=null))
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"CONFIRM requires an instance key; REJECT does not accept one");
        if(r.action()==Action.CONFIRM) {
            try { key=Long.parseLong(r.processInstanceKey()); if(key<=0)throw new NumberFormatException(); }
            catch(NumberFormatException invalid) { throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"Expected positive process instance key"); }
            var found=lookup.find(e);
            if(found.kind()!=CamundaIngestionLookup.Kind.FOUND || !key.equals(found.instanceKey()))
                throw new ResponseStatusException(HttpStatus.CONFLICT,"The supplied instance is not uniquely confirmed by Camunda");
        }
        ledger.operator(profileId,id,key,r.reason().strip());
    }
}
