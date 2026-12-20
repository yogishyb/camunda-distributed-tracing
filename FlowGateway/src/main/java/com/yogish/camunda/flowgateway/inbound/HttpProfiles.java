package com.yogish.camunda.flowgateway.inbound;

import jakarta.validation.constraints.*;
import java.util.List;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.web.server.ResponseStatusException;

@Repository
public class HttpProfiles {
    public enum Mode { DIRECT, MESSAGE_START, CALLBACK }

    public record Route(long id, String name, Mode mode, String message, int messageVersion,
                        String workflow, Integer workflowVersion, boolean active) {}

    public record Create(@NotBlank @Pattern(regexp="[A-Za-z0-9_-]{1,100}") String name,
                         @NotNull Mode mode, @Positive long messageId,
                         @Size(max=200) String workflow, @Positive Integer workflowVersion) {}

    private final JdbcTemplate db;

    public HttpProfiles(JdbcTemplate db) { this.db = db; }

    void add(Create profile) {
        boolean direct = profile.mode() == Mode.DIRECT;
        if (direct ? profile.workflow() == null || profile.workflow().isBlank()
                : profile.workflow() != null || profile.workflowVersion() != null) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Only direct starts take a workflow");
        }
        db.update("""
                insert into http_profile(name, mode, message_id, workflow, workflow_version)
                values (?,?,?,?,?)
                """, profile.name(), profile.mode().name(), profile.messageId(),
                direct ? profile.workflow().strip() : null, profile.workflowVersion());
    }

    private static final String SELECT = """
            select p.*, m.name as message_name, m.version as message_version
            from http_profile p join message_definition m on m.id = p.message_id
            """;
    private static final RowMapper<Route> ROUTE = (rs, i) -> new Route(rs.getLong("id"),
            rs.getString("name"), Mode.valueOf(rs.getString("mode")), rs.getString("message_name"),
            rs.getInt("message_version"), rs.getString("workflow"), rs.getObject("workflow_version", Integer.class),
            rs.getBoolean("active"));

    List<Route> routes(String name) {
        return name == null ? db.query(SELECT + "order by p.id desc", ROUTE)
                : db.query(SELECT + "where p.name=? and p.active", ROUTE, name);
    }

    Route get(long id) {
        return db.query(SELECT + "where p.id=?", ROUTE, id).stream().findFirst()
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Unknown HTTP profile"));
    }

    public Route resolve(String name) {
        return routes(name).stream().findFirst().orElseThrow(() ->
                new ResponseStatusException(HttpStatus.NOT_FOUND, "No active HTTP profile"));
    }

    void activate(long id, boolean active) {
        if (db.update("update http_profile set active=? where id=?", active, id) == 0)
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Unknown HTTP profile");
    }
}
