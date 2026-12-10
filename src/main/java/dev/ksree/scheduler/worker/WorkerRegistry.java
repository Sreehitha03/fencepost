package dev.ksree.scheduler.worker;

import java.sql.Array;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

/**
 * Worker Registry: records active worker nodes, their supported task types,
 * current capacity, and periodic heartbeats.
 */
@Repository
public class WorkerRegistry {

    public record WorkerInfo(
            String id,
            List<String> taskTypes,
            int capacity,
            String status,
            Instant lastHeartbeat,
            Instant createdAt) {}

    private final NamedParameterJdbcTemplate jdbc;

    public WorkerRegistry(NamedParameterJdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @Transactional
    public void register(String id, List<String> taskTypes, int capacity) {
        String[] types = taskTypes == null ? new String[0] : taskTypes.toArray(new String[0]);
        jdbc.update("""
                INSERT INTO workers (id, task_types, capacity, status, last_heartbeat)
                VALUES (:id, :types, :capacity, 'ACTIVE', now())
                ON CONFLICT (id) DO UPDATE
                SET task_types = :types, capacity = :capacity, status = 'ACTIVE', last_heartbeat = now()
                """, new MapSqlParameterSource()
                .addValue("id", id)
                .addValue("types", types)
                .addValue("capacity", capacity));
    }

    @Transactional
    public boolean heartbeat(String id) {
        int updated = jdbc.update("""
                UPDATE workers
                SET last_heartbeat = now(), status = 'ACTIVE'
                WHERE id = :id
                """, new MapSqlParameterSource("id", id));
        return updated > 0;
    }

    @Transactional
    public void markDead(String id) {
        jdbc.update("""
                UPDATE workers
                SET status = 'DEAD'
                WHERE id = :id
                """, new MapSqlParameterSource("id", id));
    }

    public Optional<WorkerInfo> find(String id) {
        List<WorkerInfo> rows = jdbc.query("""
                SELECT id, task_types, capacity, status, last_heartbeat, created_at
                FROM workers
                WHERE id = :id
                """, new MapSqlParameterSource("id", id), (rs, i) -> map(rs));
        return rows.stream().findFirst();
    }

    public List<WorkerInfo> listActive() {
        return jdbc.query("""
                SELECT id, task_types, capacity, status, last_heartbeat, created_at
                FROM workers
                WHERE status = 'ACTIVE'
                ORDER BY last_heartbeat DESC
                """, (rs, i) -> map(rs));
    }

    @Transactional
    public int reapDeadWorkers(int timeoutSeconds) {
        return jdbc.update("""
                UPDATE workers
                SET status = 'DEAD'
                WHERE status = 'ACTIVE'
                  AND last_heartbeat < now() - make_interval(secs => :timeout)
                """, new MapSqlParameterSource("timeout", timeoutSeconds));
    }

    private static WorkerInfo map(java.sql.ResultSet rs) throws SQLException {
        Array arr = rs.getArray("task_types");
        String[] types = arr == null ? new String[0] : (String[]) arr.getArray();
        OffsetDateTime hb = rs.getObject("last_heartbeat", OffsetDateTime.class);
        OffsetDateTime created = rs.getObject("created_at", OffsetDateTime.class);
        return new WorkerInfo(
                rs.getString("id"),
                List.of(types),
                rs.getInt("capacity"),
                rs.getString("status"),
                hb == null ? null : hb.toInstant(),
                created == null ? null : created.toInstant());
    }
}
