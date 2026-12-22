package com.yogish.camunda.flowmanager.deploy;

import jakarta.validation.Valid;
import jakarta.validation.constraints.*;
import java.time.OffsetDateTime;
import java.util.*;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

/** Review journal only. Approval NEVER calls Camunda or changes Gateway runtime state. */
@RestController
@RequestMapping("/api/deployments")
public class ReleaseController {
    public enum Decision { APPROVE, REJECT }
    public record Item(@NotNull UUID artifactId,@Positive int revision) {}
    public record Submit(@NotBlank @Size(max=100) String name,@NotBlank @Size(max=100) String environment,
                         @NotEmpty @Size(max=100) List<@NotNull @Valid Item> items) {}
    public record Review(@NotNull Decision decision,@NotBlank @Size(max=500) String reason) {}
    public record Release(UUID id,String name,String environment,String status,OffsetDateTime createdAt,
                          OffsetDateTime reviewedAt,String reviewReason,List<Item> items) {}
    private final JdbcTemplate db;
    public ReleaseController(JdbcTemplate db) { this.db=db; }

    @GetMapping
    public List<Release> list(@RequestParam(defaultValue="100") @Min(1) @Max(100) int limit,
                             @RequestParam(defaultValue="0") @Min(0) int offset) {
        return db.query("select id from release_request order by created_at desc,id limit ? offset ?",
                (rs,i)->rs.getObject("id",UUID.class),limit,offset).stream().map(this::get).toList();
    }

    @GetMapping("/{id}")
    public Release get(@PathVariable UUID id) {
        var items=db.query("select artifact_id,revision from release_item where release_id=? order by artifact_id",
                (rs,i)->new Item(rs.getObject("artifact_id",UUID.class),rs.getInt("revision")),id);
        return db.query("select * from release_request where id=?", (rs,i)->new Release(
                rs.getObject("id",UUID.class),rs.getString("name"),rs.getString("environment"),rs.getString("status"),
                rs.getObject("created_at",OffsetDateTime.class),rs.getObject("reviewed_at",OffsetDateTime.class),
                rs.getString("review_reason"),items),id).stream().findFirst()
                .orElseThrow(()->new ResponseStatusException(HttpStatus.NOT_FOUND,"Release not found"));
    }

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    @Transactional
    public Release submit(@Valid @RequestBody Submit request) {
        Set<UUID> seen=new HashSet<>();
        for(Item item:request.items()) {
            if(!seen.add(item.artifactId()))
                throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"Choose one revision per artifact");
            if(!Boolean.TRUE.equals(db.queryForObject("select exists(select 1 from design_revision where artifact_id=? and revision=?)",
                    Boolean.class,item.artifactId(),item.revision())))
                throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"Referenced design revision does not exist");
        }
        UUID id=UUID.randomUUID();
        db.update("insert into release_request(id,name,environment,status) values(?,?,?,'PENDING_REVIEW')",
                id,request.name().strip(),request.environment().strip());
        for(Item item:request.items()) db.update("insert into release_item(release_id,artifact_id,revision) values(?,?,?)",
                id,item.artifactId(),item.revision());
        return get(id);
    }

    @PostMapping("/{id}/review")
    @Transactional
    public Release review(@PathVariable UUID id,@Valid @RequestBody Review request) {
        get(id);
        String status=request.decision()==Decision.APPROVE?"APPROVED":"REJECTED";
        if(db.update("update release_request set status=?,review_reason=?,reviewed_at=now() where id=? and status='PENDING_REVIEW'",
                status,request.reason().strip(),id)!=1)
            throw new ResponseStatusException(HttpStatus.CONFLICT,"Release already reviewed");
        return get(id);
    }
}
