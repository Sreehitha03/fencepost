package dev.ksree.scheduler;

import com.fasterxml.jackson.databind.JsonNode;
import dev.ksree.scheduler.DagValidator.Edge;
import java.sql.Array;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

/** Creates workflows (workflow row, one job per task, dependency rows, CREATED events) and reads them back. */
@Repository
public class WorkflowRepository {

    public static final String DEFAULT_POLICY = "SKIP_DESCENDANTS";
    public static final Set<String> POLICIES = Set.of("SKIP_DESCENDANTS", "FAIL_FAST");
    private static final List<String> JOB_STATUSES =
            List.of("BLOCKED", "PENDING", "RUNNING", "SUCCEEDED", "DEAD", "SKIPPED");

    /** priority: -100..100 (default 0). runAt: do not start before this instant (default: as soon as eligible). */
    public record TaskSpec(String key, String type, JsonNode payload, Integer maxAttempts,
                           Integer priority, Instant runAt, String compensationType) {
        public TaskSpec(String key, String type, JsonNode payload, Integer maxAttempts,
                        Integer priority, Instant runAt) {
            this(key, type, payload, maxAttempts, priority, runAt, null);
        }
        public TaskSpec(String key, String type, JsonNode payload, Integer maxAttempts) {
            this(key, type, payload, maxAttempts, null, null, null);
        }
    }

    public record WorkflowView(UUID id, String name, String status, String failurePolicy,
                               Instant createdAt, Instant finishedAt, Map<String, Integer> taskCounts,
                               String tenantId) {
        public WorkflowView(UUID id, String name, String status, String failurePolicy,
                            Instant createdAt, Instant finishedAt, Map<String, Integer> taskCounts) {
            this(id, name, status, failurePolicy, createdAt, finishedAt, taskCounts, "default");
        }
    }

    public record TaskView(UUID id, String key, String type, String status, int attempts, int maxAttempts,
                           int priority, int basePriority, String lastError, Instant runAt, Instant finishedAt, List<String> dependsOn) {
    }

    public record EventView(long id, UUID jobId, String taskKey, String type, Integer attempt,
                            String workerId, String detail, Instant createdAt) {
    }

    private final NamedParameterJdbcTemplate jdbc;
    private dev.ksree.scheduler.saga.SagaRepository sagaRepo;

    public WorkflowRepository(NamedParameterJdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @org.springframework.beans.factory.annotation.Autowired(required = false)
    public void setSagaRepo(dev.ksree.scheduler.saga.SagaRepository sagaRepo) {
        this.sagaRepo = sagaRepo;
    }

    @Transactional
    public UUID create(String name, List<TaskSpec> tasks, List<Edge> edges) {
        return create(name, DEFAULT_POLICY, tasks, edges, "default");
    }

    @Transactional
    public UUID create(String name, String failurePolicy, List<TaskSpec> tasks, List<Edge> edges) {
        return create(name, failurePolicy, tasks, edges, "default");
    }

    /**
     * Tasks without dependencies start PENDING (claimable now); the rest start BLOCKED until
     * JobRepository.complete() unblocks them. An invalid graph throws before anything is written.
     */
    @Transactional
    public UUID create(String name, String failurePolicy, List<TaskSpec> tasks, List<Edge> edges, String tenantId) {
        tasks = tasks == null ? List.of() : tasks;
        edges = edges == null ? List.of() : edges;
        List<String> topoOrder = DagValidator.validate(tasks.stream().map(TaskSpec::key).toList(), edges);
        Map<String, Integer> topoIndex = new HashMap<>();
        for (int i = 0; i < topoOrder.size(); i++) {
            topoIndex.put(topoOrder.get(i), i);
        }

        String tenant = tenantId == null ? "default" : tenantId;
        UUID workflowId = jdbc.queryForObject(
                "INSERT INTO workflows (name, failure_policy, tenant_id) VALUES (:name, :policy, :tenant) RETURNING id",
                new MapSqlParameterSource().addValue("name", name)
                        .addValue("policy", failurePolicy == null ? DEFAULT_POLICY : failurePolicy)
                        .addValue("tenant", tenant),
                UUID.class);
        jdbc.update("INSERT INTO job_events (workflow_id, event_type) VALUES (:wf, 'WORKFLOW_CREATED')",
                new MapSqlParameterSource("wf", workflowId));

        Set<String> hasParent = edges.stream().map(Edge::after).collect(Collectors.toSet());
        Map<String, UUID> jobIds = new HashMap<>();
        for (TaskSpec t : tasks) {
            String status = hasParent.contains(t.key()) ? "BLOCKED" : "PENDING";
            UUID jobId = insertJob(workflowId, t, status, tenant);
            jobIds.put(t.key(), jobId);
            jdbc.update("""
                    INSERT INTO job_events (workflow_id, job_id, event_type, detail)
                    VALUES (:wf, :job, 'CREATED', :status)
                    """, new MapSqlParameterSource()
                    .addValue("wf", workflowId).addValue("job", jobId).addValue("status", status));

            if (sagaRepo != null && t.compensationType() != null && !t.compensationType().isBlank()) {
                int stepOrder = topoIndex.getOrDefault(t.key(), 0);
                sagaRepo.register(workflowId, jobId, stepOrder, t.compensationType(), 3);
            }
        }

        for (Edge e : edges) {
            jdbc.update("""
                    INSERT INTO task_dependencies (job_id, depends_on_job_id)
                    VALUES (:job, :parent)
                    ON CONFLICT DO NOTHING
                    """, new MapSqlParameterSource()
                    .addValue("job", jobIds.get(e.after()))
                    .addValue("parent", jobIds.get(e.before())));
        }
        return workflowId;
    }

    private UUID insertJob(UUID workflowId, TaskSpec t, String status, String tenantId) {
        String sql = """
                INSERT INTO jobs (workflow_id, task_key, type, payload, status, max_attempts, run_at,
                                  priority, base_priority, tenant_id)
                VALUES (:workflowId, :key, :type, CAST(:payload AS jsonb), :status, COALESCE(:maxAttempts, 5),
                        COALESCE(:runAt, now()), COALESCE(CAST(:priority AS int), 0), COALESCE(CAST(:priority AS int), 0),
                        COALESCE(:tenantId, 'default'))
                RETURNING id
                """;
        var p = new MapSqlParameterSource()
                .addValue("workflowId", workflowId)
                .addValue("key", t.key())
                .addValue("type", t.type())
                .addValue("payload", t.payload() == null ? "{}" : t.payload().toString())
                .addValue("status", status)
                .addValue("maxAttempts", t.maxAttempts())
                .addValue("priority", t.priority())
                .addValue("runAt", t.runAt() == null ? null : java.sql.Timestamp.from(t.runAt()))
                .addValue("tenantId", tenantId == null ? "default" : tenantId);
        return jdbc.queryForObject(sql, p, UUID.class);
    }

    /**
     * The status shown here is the stored one, except RUNNING is reported as WAITING when nothing is executing
     * and everything left is in retry backoff or delayed. WAITING-for-retry is derived, not stored: a stored
     * value would go stale the moment the retry's run_at passes, and nothing would be there to flip it back.
     * REPEATABLE READ so the status and the counts come from one snapshot.
     */
    @Transactional(readOnly = true, isolation = Isolation.REPEATABLE_READ)
    public Optional<WorkflowView> find(UUID id) {
        var p = new MapSqlParameterSource("id", id);
        List<WorkflowView> rows = jdbc.query("""
                SELECT w.id, w.name, w.failure_policy, w.created_at, w.finished_at, w.tenant_id,
                       CASE WHEN w.status = 'RUNNING'
                             AND NOT EXISTS (SELECT 1 FROM jobs j WHERE j.workflow_id = w.id AND j.status = 'RUNNING')
                             AND NOT EXISTS (SELECT 1 FROM jobs j WHERE j.workflow_id = w.id
                                             AND j.status = 'PENDING' AND j.run_at <= now())
                             AND EXISTS (SELECT 1 FROM jobs j WHERE j.workflow_id = w.id
                                         AND j.status = 'PENDING' AND j.run_at > now())
                            THEN 'WAITING' ELSE w.status END AS status
                FROM workflows w WHERE w.id = :id
                """, p, (rs, i) -> new WorkflowView(
                rs.getObject("id", UUID.class), rs.getString("name"), rs.getString("status"),
                rs.getString("failure_policy"), instant(rs.getObject("created_at", OffsetDateTime.class)),
                instant(rs.getObject("finished_at", OffsetDateTime.class)), null, rs.getString("tenant_id")));
        if (rows.isEmpty()) {
            return Optional.empty();
        }
        Map<String, Integer> counts = new LinkedHashMap<>();
        JOB_STATUSES.forEach(s -> counts.put(s, 0));
        jdbc.query("SELECT status, count(*) AS n FROM jobs WHERE workflow_id = :id GROUP BY status", p,
                rs -> {
                    counts.put(rs.getString("status"), rs.getInt("n"));
                });
        WorkflowView w = rows.get(0);
        return Optional.of(new WorkflowView(w.id(), w.name(), w.status(), w.failurePolicy(),
                w.createdAt(), w.finishedAt(), counts, w.tenantId()));
    }

    public boolean exists(UUID id) {
        Integer n = jdbc.queryForObject("SELECT count(*) FROM workflows WHERE id = :id",
                new MapSqlParameterSource("id", id), Integer.class);
        return n != null && n > 0;
    }

    public List<TaskView> tasks(UUID workflowId) {
        return jdbc.query("""
                SELECT j.id, j.task_key, j.type, j.status, j.attempts, j.max_attempts, j.priority, j.base_priority,
                       j.last_error,
                       j.run_at, j.finished_at,
                       COALESCE((SELECT array_agg(p.task_key ORDER BY p.task_key)
                                 FROM task_dependencies d JOIN jobs p ON p.id = d.depends_on_job_id
                                 WHERE d.job_id = j.id), CAST('{}' AS text[])) AS depends_on
                FROM jobs j
                WHERE j.workflow_id = :id
                ORDER BY j.task_key
                """, new MapSqlParameterSource("id", workflowId), (rs, i) -> {
            Array deps = rs.getArray("depends_on");
            return new TaskView(rs.getObject("id", UUID.class), rs.getString("task_key"), rs.getString("type"),
                    rs.getString("status"), rs.getInt("attempts"), rs.getInt("max_attempts"),
                    rs.getInt("priority"), rs.getInt("base_priority"), rs.getString("last_error"), instant(rs.getObject("run_at", OffsetDateTime.class)),
                    instant(rs.getObject("finished_at", OffsetDateTime.class)),
                    List.of(stringArray(deps)));
        });
    }

    /** Oldest first, paged by event id: pass the last id you saw as {@code after}. */
    public List<EventView> events(UUID workflowId, long after, int limit) {
        return jdbc.query("""
                SELECT e.id, e.job_id, j.task_key, e.event_type, e.attempt, e.worker_id, e.detail, e.created_at
                FROM job_events e LEFT JOIN jobs j ON j.id = e.job_id
                WHERE e.workflow_id = :id AND e.id > :after
                ORDER BY e.id
                LIMIT :limit
                """, new MapSqlParameterSource().addValue("id", workflowId)
                .addValue("after", after).addValue("limit", limit), (rs, i) -> new EventView(
                rs.getLong("id"), rs.getObject("job_id", UUID.class), rs.getString("task_key"),
                rs.getString("event_type"), rs.getObject("attempt", Integer.class), rs.getString("worker_id"),
                rs.getString("detail"), instant(rs.getObject("created_at", OffsetDateTime.class))));
    }

    private static String[] stringArray(Array a) throws SQLException {
        return a == null ? new String[0] : (String[]) a.getArray();
    }

    private static Instant instant(OffsetDateTime t) {
        return t == null ? null : t.toInstant();
    }
}
