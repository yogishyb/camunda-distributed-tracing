package com.yogish.camunda.flowmanager.designer;

import com.fasterxml.jackson.databind.JsonNode;
import jakarta.validation.Valid;
import jakarta.validation.constraints.*;
import java.nio.charset.StandardCharsets;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/api/design/artifacts")
public class DesignController {
    public enum Kind { WORKFLOW, MESSAGE, CONNECTION, MAPPING }
    public record Artifact(UUID id, Kind kind, String name, int latestRevision, OffsetDateTime createdAt) {}
    public record Revision(UUID artifactId, int revision, String content, OffsetDateTime createdAt) {}
    public record Create(@NotNull Kind kind, @NotBlank @Size(max=100) String name, @NotNull JsonNode content) {}
    public record Update(@Positive int expectedRevision, @NotNull JsonNode content) {}

    private final JdbcTemplate db;
    public DesignController(JdbcTemplate db) { this.db = db; }

    @GetMapping
    public List<Artifact> list(@RequestParam(defaultValue="100") @Min(1) @Max(100) int limit,
                              @RequestParam(defaultValue="0") @Min(0) int offset) {
        return db.query("select * from design_artifact order by created_at desc,id limit ? offset ?",
                (rs,i) -> new Artifact(rs.getObject("id", UUID.class),Kind.valueOf(rs.getString("kind")),
                        rs.getString("name"),rs.getInt("latest_revision"),rs.getObject("created_at",OffsetDateTime.class)),limit,offset);
    }

    @GetMapping("/{id}/revisions/{revision}")
    public Revision revision(@PathVariable UUID id,@PathVariable int revision) {
        return db.query("select artifact_id,revision,content::text,created_at from design_revision where artifact_id=? and revision=?",
                (rs,i) -> new Revision(rs.getObject("artifact_id",UUID.class),rs.getInt("revision"),
                        rs.getString("content"),rs.getObject("created_at",OffsetDateTime.class)),id,revision)
                .stream().findFirst().orElseThrow(()->new ResponseStatusException(HttpStatus.NOT_FOUND,"Revision not found"));
    }

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    @Transactional
    public Revision create(@Valid @RequestBody Create request) {
        validate(request.content());
        UUID id=UUID.randomUUID();
        try {
            db.update("insert into design_artifact(id,kind,name,latest_revision) values(?,?,?,1)",
                    id,request.kind().name(),request.name().strip());
        } catch(DuplicateKeyException conflict) {
            throw new ResponseStatusException(HttpStatus.CONFLICT,"An artifact of this kind and name already exists");
        }
        return insert(id,1,request.content());
    }

    @PostMapping("/{id}/revisions")
    @ResponseStatus(HttpStatus.CREATED)
    @Transactional
    public Revision append(@PathVariable UUID id,@Valid @RequestBody Update request) {
        validate(request.content());
        var current=db.query("select latest_revision from design_artifact where id=? for update",
                (rs,i)->rs.getInt(1),id).stream().findFirst()
                .orElseThrow(()->new ResponseStatusException(HttpStatus.NOT_FOUND,"Artifact not found"));
        if(current!=request.expectedRevision())
            throw new ResponseStatusException(HttpStatus.CONFLICT,"Draft changed; reload the latest revision before saving");
        int next=Math.addExact(current,1);
        Revision result=insert(id,next,request.content());
        db.update("update design_artifact set latest_revision=? where id=?",next,id);
        return result;
    }

    private Revision insert(UUID id,int revision,JsonNode content) {
        db.update("insert into design_revision(artifact_id,revision,content) values(?,?,?::jsonb)",id,revision,content.toString());
        return revision(id,revision);
    }

    private static void validate(JsonNode content) {
        if(content==null || !content.isObject() || content.toString().getBytes(StandardCharsets.UTF_8).length>5*1024*1024)
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"Content must be a JSON object of at most 5 MiB (UTF-8)");
    }
}
