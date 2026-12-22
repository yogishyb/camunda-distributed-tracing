package com.yogish.camunda.flowgateway.inbound;

import com.yogish.camunda.common.model.WorkflowContext.Origin;
import java.util.List;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

@Slf4j
@Repository
public class ProfileInstances {
    record Entry(long cursor, long key) {}
    private final JdbcTemplate db;

    public ProfileInstances(JdbcTemplate db) { this.db = db; }

    public void record(Origin origin, long key) {
        if (origin == null) return;
        try {
            db.update("""
                    insert into connection_profile_instance(profile_type, profile_id, process_instance_key)
                    values (?,?,?) on conflict (process_instance_key) do nothing
                    """, origin.transport(), origin.id(), key);
        } catch (DataAccessException failure) {
            // Zeebe already accepted this start. Retrying ingestion would create another instance.
            log.error("History write failed for {} profile {} instance {}",
                    origin.transport(), origin.id(), key, failure);
        }
    }

    boolean contains(Origin origin, long key) {
        return Boolean.TRUE.equals(db.queryForObject("""
                select exists (select 1 from connection_profile_instance
                    where profile_type=? and profile_id=? and process_instance_key=?)
                """, Boolean.class, origin.transport(), origin.id(), key));
    }

    List<Entry> page(Origin origin, long before, int limit) {
        return db.query("""
                select entry_id, process_instance_key from connection_profile_instance
                where profile_type=? and profile_id=? and entry_id < ?
                order by entry_id desc limit ?
                """, (rs, i) -> new Entry(rs.getLong(1), rs.getLong(2)),
                origin.transport(), origin.id(), before, limit);
    }
}
