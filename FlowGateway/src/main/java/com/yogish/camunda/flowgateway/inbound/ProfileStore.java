package com.yogish.camunda.flowgateway.inbound;

import com.fasterxml.jackson.databind.JsonNode;
import jakarta.validation.constraints.*;
import java.util.List;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.web.server.ResponseStatusException;

record Definition(@NotBlank @Pattern(regexp="[A-Za-z_][A-Za-z0-9_]{0,99}") String name,
                  @Positive int version, @Size(max=500) String description, @NotNull JsonNode sample) {}

record NewProfile(@NotBlank @Size(max=100) String name, @NotBlank String cluster,
                  @NotBlank @Size(max=249) String topic, @NotBlank @Size(max=200) String groupId,
                  @Positive long messageId, @NotBlank @Size(max=200) String workflow,
                  @Positive Integer workflowVersion, @Min(1) @Max(64) Integer concurrency) {
    NewProfile(String name,String cluster,String topic,String groupId,long messageId,String workflow,Integer workflowVersion) {
        this(name,cluster,topic,groupId,messageId,workflow,workflowVersion,1);
    }
    int listenerConcurrency() { return concurrency==null?1:concurrency; }
}

record Profile(long id, String name, String cluster, String topic, String groupId, String message,
               int messageVersion, String workflow, Integer workflowVersion, boolean active, int concurrency) {
    Profile(long id,String name,String cluster,String topic,String groupId,String message,int messageVersion,
            String workflow,Integer workflowVersion,boolean active) {
        this(id,name,cluster,topic,groupId,message,messageVersion,workflow,workflowVersion,active,1);
    }
}

@Repository
class ProfileStore {
    private final JdbcTemplate db;
    ProfileStore(JdbcTemplate db) { this.db = db; }

    List<?> definitions() {
        return db.queryForList("select id,name,version,description,sample::text as sample from message_definition order by name,version desc");
    }

    void add(Definition d) {
        db.update("insert into message_definition(name,version,description,sample) values(?,?,coalesce(?,''),?::jsonb)",
                d.name(), d.version(), d.description(), d.sample().toString());
    }

    void add(NewProfile p) {
        db.update("""
                insert into inbound_profile(name,cluster_name,topic,group_id,message_id,workflow,workflow_version,concurrency)
                values(?,?,?,?,?,?,?,?)
                """, p.name().strip(), p.cluster(), p.topic(), p.groupId().strip(), p.messageId(),
                p.workflow().strip(), p.workflowVersion(), p.listenerConcurrency());
    }

    List<Profile> profiles(Long id) {
        return db.query("""
                select p.*, m.name as message_name, m.version as message_version
                from inbound_profile p join message_definition m on p.message_id=m.id
                """ + (id == null ? "order by p.id desc" : "where p.id=?"),
                (rs, i) -> new Profile(rs.getLong("id"), rs.getString("name"), rs.getString("cluster_name"),
                rs.getString("topic"), rs.getString("group_id"), rs.getString("message_name"),
                rs.getInt("message_version"), rs.getString("workflow"), rs.getObject("workflow_version", Integer.class),
                rs.getBoolean("active"),rs.getInt("concurrency")), id == null ? new Object[0] : new Object[]{id});
    }

    Profile get(long id) {
        return profiles(id).stream().findFirst().orElseThrow(() ->
                new ResponseStatusException(HttpStatus.NOT_FOUND, "Profile missing"));
    }

    void activate(long id, boolean active) {
        db.update("update inbound_profile set active=? where id=?", active, id);
    }
}
