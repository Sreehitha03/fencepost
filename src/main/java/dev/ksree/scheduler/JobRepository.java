package dev.ksree.scheduler;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.ksree.scheduler.outbox.OutboxRepository;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.lang.Nullable;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

/**
 * All SQL lives here on purpose: the claim and fenced-update statements ARE the design.
 */
@Repository
public class JobRepository {

    /** What a fenced UPDATE ... RETURNING hands back: the job's new status and its workflow (null for plain jobs). */
    private record Outcome(String status, UUID workflowId) {
    }

    private record Reaped(UUID id, String status, int attempts, UUID workflowId, String detail) {
    }

    private final NamedParameterJdbcTemplate jdbc;
    private final ObjectMapper mapper;
    private final WorkflowLifecycle lifecycle;
    private final OutboxRepository outbox;

    // Optional: null when no saga steps are registered (plain jobs).
    // Setter-injected to avoid a circular dependency and to keep existing tests working.
    @Nullable
    private dev.ksree.scheduler.saga.SagaRepository sagaRepo;

    public JobRepository(NamedParameterJdbcTemplate jdbc, ObjectMapper mapper,
                         WorkflowLifecycle lifecycle,
                         OutboxRepository outbox) {
        this.jdbc = jdbc;
        this.mapper = mapper;
        this.lifecycle = lifecycle;
        this.outbox = outbox;
    }

    @Autowired(required = false)
    public void setSagaRepo(dev.ksree.scheduler.saga.SagaRepository sagaRepo) {
        this.sagaRepo = sagaRepo;
    }

    public static final int MIN_PRIORITY = -100;
    public static final int MAX_PRIORITY = 100;

    public UUID submit(String queue, String type, JsonNode payload, Instant runAt, Integer maxAttempts) {
        return submit(queue, type, payload, runAt, maxAttempts, null, "default");
    }

    /** {@code priority}: higher runs first, MIN_PRIORITY..MAX_PRIORITY, default 0. */
    public UUID submit(String queue, String type, JsonNode payload, Instant runAt, Integer maxAttempts,
                       Integer priority) {
        return submit(queue, type, payload, runAt, maxAttempts, priority, "default");
    }

    public UUID submit(String queue, String type, JsonNode payload, Instant runAt, Integer maxAttempts,
                       Integer priority, String tenantId) {
        String sql = """
                INSERT INTO jobs (queue, type, payload, run_at, max_attempts, priority, base_priority, tenant_id)
                VALUES (:queue, :type, CAST(:payload AS jsonb),
                        COALESCE(:runAt, now()), COALESCE(:maxAttempts, 5),
                        COALESCE(CAST(:priority AS int), 0), COALESCE(CAST(:priority AS int), 0),
                        COALESCE(:tenantId, 'default'))
                RETURNING id
                """;
        var p = new MapSqlParameterSource()
                .addValue("queue", queue == null ? "default" : queue)
                .addValue("type", type)
                .addValue("payload", payload == null ? "{}" : payload.toString())
                .addValue("runAt", runAt == null ? null : java.sql.Timestamp.from(runAt))
                .addValue("maxAttempts", maxAttempts)
                .addValue("priority", priority)
                .addValue("tenantId", tenantId == null ? "default" : tenantId);
        return jdbc.queryForObject(sql, p, UUID.class);
    }

    public Optional<Job> findById(UUID id) {
        List<Job> rows = jdbc.query("SELECT * FROM jobs WHERE id = :id",
                new MapSqlParameterSource("id", id), mapperFn());
        return rows.stream().findFirst();
    }

    public List<Job> list(String status, int limit) {
        var p = new MapSqlParameterSource().addValue("limit", limit);
        String where = "";
        if (status != null) {
            where = "WHERE status = :status ";
            p.addValue("status", status);
        }
        return jdbc.query("SELECT * FROM jobs " + where + "ORDER BY created_at DESC LIMIT :limit", p, mapperFn());
    }

    /**
     * Atomically claim up to {@code batch} due jobs. One statement, one short transaction.
     * The caller executes the jobs AFTER this returns, never inside a transaction.
     */
    public List<Job> claim(String workerId, int batch, int leaseSeconds) {
        return claim(workerId, batch, leaseSeconds, null, null);
    }

    public List<Job> claim(String workerId, int batch, int leaseSeconds, String tenantId) {
        return claim(workerId, batch, leaseSeconds, tenantId, null);
    }

    public List<Job> claim(String workerId, int batch, int leaseSeconds, String tenantId, List<String> taskTypes) {
        String tenantFilter = tenantId == null ? "" : "AND j.tenant_id = :tenantId ";
        String typeFilter = (taskTypes == null || taskTypes.isEmpty()) ? "" : "AND j.type IN (:taskTypes) ";
        String sql = """
                WITH next AS (
                  SELECT j.id FROM jobs j
                  WHERE j.status = 'PENDING' AND j.run_at <= now() """ + tenantFilter + typeFilter + """
                    AND NOT EXISTS (
                      SELECT 1 FROM tenant_policies tp
                      WHERE tp.tenant_id = j.tenant_id
                        AND (SELECT count(*) FROM jobs r WHERE r.tenant_id = j.tenant_id AND r.status = 'RUNNING') >= tp.max_concurrent_tasks
                    )
                  ORDER BY j.priority DESC, j.run_at
                  LIMIT :batch
                  FOR UPDATE OF j SKIP LOCKED
                ),
                claimed AS (
                  UPDATE jobs j
                  SET status = 'RUNNING',
                      locked_by = :workerId,
                      lease_expires_at = now() + make_interval(secs => :lease),
                      attempts = j.attempts + 1,
                      fencing_token = j.fencing_token + 1,
                      updated_at = now()
                  FROM next
                  WHERE j.id = next.id
                  RETURNING j.*
                ),
                audit AS (
                  INSERT INTO job_events (workflow_id, job_id, event_type, attempt, worker_id)
                  SELECT workflow_id, id, 'CLAIMED', attempts, locked_by FROM claimed
                  WHERE workflow_id IS NOT NULL
                )
                SELECT * FROM claimed
                """;
        var p = new MapSqlParameterSource()
                .addValue("batch", batch)
                .addValue("workerId", workerId)
                .addValue("lease", leaseSeconds);
        if (tenantId != null) {
            p.addValue("tenantId", tenantId);
        }
        if (taskTypes != null && !taskTypes.isEmpty()) {
            p.addValue("taskTypes", taskTypes);
        }
        return jdbc.query(sql, p, mapperFn());
    }

    /**
     * Fenced: returns false if this worker no longer holds the lease. Caller must discard its result.
     * {@code attempt} is the fencing token: attempts is bumped on every claim, so a stale holder
     * (even one with the same workerId) carries an old attempt number and is rejected.
     * Marking the job SUCCEEDED and unblocking its children is ONE transaction, so a crash can't strand a child.
     */
    @Transactional
    public boolean complete(UUID id, String workerId, int attempt) {
        return complete(id, workerId, attempt, attempt);
    }

    /**
     * Fenced completion: returns false if this worker no longer holds the lease.
     * {@code fencingToken} is monotonically incremented on claim. If the worker's lease expired
     * and another worker claimed the task, the database fencingToken has changed and this write is rejected.
     */
    @Transactional
    public boolean complete(UUID id, String workerId, int attempt, long fencingToken) {
        String sql = """
                UPDATE jobs
                SET status = 'SUCCEEDED', finished_at = now(), updated_at = now(), last_error = NULL
                WHERE id = :id AND locked_by = :workerId AND status = 'RUNNING' AND fencing_token = :fencingToken
                RETURNING status, workflow_id
                """;
        List<Outcome> rows = jdbc.query(sql, new MapSqlParameterSource()
                .addValue("id", id).addValue("workerId", workerId)
                .addValue("attempt", attempt).addValue("fencingToken", fencingToken), outcomeMapper());
        if (rows.isEmpty()) {
            return false;
        }
        lifecycle.recordJobEvent(id, "SUCCEEDED", attempt, workerId, null);
        unblockChildren(id);
        // Mark the saga step COMPLETED in the same transaction (no-op if no step registered).
        if (sagaRepo != null) sagaRepo.markCompleted(id);
        lifecycle.settle(rows.get(0).workflowId());
        return true;
    }

    /**
     * Move BLOCKED children of a just-finished job to PENDING once ALL their parents have SUCCEEDED.
     * <p>
     * The children are locked first, in a separate statement. Without that lock, two parents finishing at the
     * same moment each run this check in their own transaction (READ COMMITTED), each still sees the other
     * parent as unfinished, and the child stays BLOCKED forever. With the lock the second transaction waits,
     * and its next statement gets a fresh snapshot that includes the first parent's commit.
     * ORDER BY id keeps the lock order the same everywhere, so two transactions can't deadlock.
     * FOR NO KEY UPDATE (not FOR UPDATE) because job_events' foreign keys take KEY SHARE locks on these rows.
     * Only BLOCKED rows are touched, so a SKIPPED child (an upstream parent is DEAD) can never be revived here.
     * run_at becomes "now" unless the task has a later start time: waiting (and aging) starts when the task
     * becomes eligible, not when the workflow was submitted, and a delayed task keeps its start time.
     */
    private void unblockChildren(UUID parentId) {
        var p = new MapSqlParameterSource("id", parentId);
        jdbc.queryForList("""
                SELECT id FROM jobs
                WHERE status = 'BLOCKED'
                  AND id IN (SELECT job_id FROM task_dependencies WHERE depends_on_job_id = :id)
                ORDER BY id
                FOR NO KEY UPDATE
                """, p, UUID.class);

        // Unblock and collect the newly-PENDING tasks so we can emit one outbox event per task.
        record Unblocked(UUID jobId, UUID workflowId) {}
        List<Unblocked> unblocked = jdbc.query("""
                WITH unblocked AS (
                    UPDATE jobs c
                    SET status = 'PENDING', run_at = GREATEST(c.run_at, now()), updated_at = now()
                    WHERE c.status = 'BLOCKED'
                      AND c.id IN (SELECT job_id FROM task_dependencies WHERE depends_on_job_id = :id)
                      AND NOT EXISTS (
                          SELECT 1 FROM task_dependencies d
                          JOIN jobs p ON p.id = d.depends_on_job_id
                          WHERE d.job_id = c.id AND p.status <> 'SUCCEEDED')
                    RETURNING c.id, c.workflow_id
                ),
                audit AS (
                    INSERT INTO job_events (workflow_id, job_id, event_type, detail)
                    SELECT workflow_id, id, 'UNBLOCKED', 'all dependencies succeeded' FROM unblocked
                )
                SELECT id, workflow_id FROM unblocked
                """, p, (rs, i) -> new Unblocked(
                rs.getObject("id", UUID.class),
                rs.getObject("workflow_id", UUID.class)));

        // Emit one outbox event per newly-eligible workflow task (same transaction).
        for (Unblocked u : unblocked) {
            if (u.workflowId() != null) {
                String payload = "{\"jobId\":\"" + u.jobId() + "\",\"workflowId\":\"" + u.workflowId() + "\"}";
                outbox.insertEvent("task.dispatch", payload);
            }
        }
    }

    /**
     * Fenced failure. Retries (back to PENDING with a delay) until attempts are exhausted, then DEAD.
     * Week 1 uses a fixed delay; exponential backoff + jitter comes in week 3.
     * When the job goes DEAD, its downstream tasks are skipped and the workflow is settled in the SAME transaction.
     * A duplicate failure report finds the job no longer RUNNING, matches no row and returns false: nothing happens twice.
     */
    @Transactional
    public boolean fail(UUID id, String workerId, int attempt, String error, int retryDelaySeconds) {
        return fail(id, workerId, attempt, attempt, error, retryDelaySeconds);
    }

    @Transactional
    public boolean fail(UUID id, String workerId, int attempt, long fencingToken, String error, int retryDelaySeconds) {
        String sql = """
                UPDATE jobs
                SET status = CASE WHEN attempts >= max_attempts THEN 'DEAD' ELSE 'PENDING' END,
                    run_at = CASE WHEN attempts >= max_attempts THEN run_at
                                  ELSE now() + make_interval(secs => :delay) END,
                    finished_at = CASE WHEN attempts >= max_attempts THEN now() ELSE NULL END,
                    last_error = :error,
                    locked_by = NULL,
                    lease_expires_at = NULL,
                    updated_at = now()
                WHERE id = :id AND locked_by = :workerId AND status = 'RUNNING' AND fencing_token = :fencingToken
                RETURNING status, workflow_id
                """;
        List<Outcome> rows = jdbc.query(sql, new MapSqlParameterSource()
                .addValue("id", id).addValue("workerId", workerId)
                .addValue("attempt", attempt).addValue("fencingToken", fencingToken)
                .addValue("error", truncate(error, 2000))
                .addValue("delay", retryDelaySeconds), outcomeMapper());
        if (rows.isEmpty()) {
            return false;
        }
        Outcome o = rows.get(0);
        boolean dead = "DEAD".equals(o.status());
        lifecycle.recordJobEvent(id, dead ? "DEAD" : "RETRY_SCHEDULED", attempt, workerId, truncate(error, 2000));
        if (dead) {
            lifecycle.skipDownstream(id, o.workflowId());
            lifecycle.settle(o.workflowId());
        }
        return true;
    }

    /**
     * Priority aging. A PENDING job that has been eligible for N whole steps gets
     * priority = base_priority + min(maxBoost, N). Stateless and idempotent: it only ever raises a job to the value
     * the formula gives for "now", so running it twice, or from every worker process, is harmless.
     * {@code asOf} lets tests move the clock; null means the database's now().
     * Cost is proportional to the number of due PENDING jobs older than one step.
     * Returns how many jobs were boosted.
     */
    public int ageWaitingJobs(int stepSeconds, int maxBoost, int batch, Instant asOf) {
        if (stepSeconds < 1 || maxBoost < 0 || batch < 1) {
            throw new IllegalArgumentException("stepSeconds >= 1, maxBoost >= 0, batch >= 1 required");
        }
        String sql = """
                UPDATE jobs j
                SET priority = t.target, updated_at = now()
                FROM (
                    SELECT id, target FROM (
                        SELECT id, priority,
                               base_priority + LEAST(CAST(:maxBoost AS int), CAST(FLOOR(
                                   EXTRACT(EPOCH FROM (COALESCE(CAST(:asOf AS timestamptz), now()) - run_at))
                                   / :stepSeconds) AS int)) AS target
                        FROM jobs
                        WHERE status = 'PENDING'
                          AND run_at <= COALESCE(CAST(:asOf AS timestamptz), now()) - make_interval(secs => :stepSeconds)
                    ) s
                    WHERE priority < target
                    LIMIT :batch
                ) t
                WHERE j.id = t.id AND j.status = 'PENDING' AND j.priority < t.target
                """;
        return jdbc.update(sql, new MapSqlParameterSource()
                .addValue("maxBoost", maxBoost).addValue("stepSeconds", stepSeconds).addValue("batch", batch)
                .addValue("asOf", asOf == null ? null : java.sql.Timestamp.from(asOf)));
    }

    public int ageWaitingJobs(int stepSeconds, int maxBoost, int batch) {
        return ageWaitingJobs(stepSeconds, maxBoost, batch, null);
    }

    /**
     * Heartbeat: push out the lease on every job this worker still holds.
     * Returns the ids still held. A job the worker believes it is running but that is missing
     * from this list has been reclaimed by the reaper and must be abandoned.
     */
    public List<UUID> extendLeases(String workerId, int leaseSeconds) {
        String sql = """
                UPDATE jobs
                SET lease_expires_at = now() + make_interval(secs => :lease), updated_at = now()
                WHERE locked_by = :workerId AND status = 'RUNNING'
                RETURNING id
                """;
        return jdbc.queryForList(sql, new MapSqlParameterSource()
                .addValue("workerId", workerId).addValue("lease", leaseSeconds), UUID.class);
    }

    /**
     * Reaper: requeue RUNNING jobs whose lease expired (worker crashed, hung, or partitioned).
     * attempts was already incremented at claim time, so a job that keeps killing workers
     * runs out of attempts and goes DEAD instead of crash-looping forever.
     * SKIP LOCKED makes it safe to run a reaper in every worker.
     * A job buried here is DEAD like any other: its downstream tasks are skipped and its workflow settled.
     */
    @Transactional
    public int reapExpired(int batch) {
        String sql = """
                UPDATE jobs
                SET status = CASE WHEN attempts >= max_attempts THEN 'DEAD' ELSE 'PENDING' END,
                    run_at = now(),
                    finished_at = CASE WHEN attempts >= max_attempts THEN now() ELSE NULL END,
                    last_error = 'lease expired (was held by ' || COALESCE(locked_by, '?') || ')',
                    locked_by = NULL,
                    lease_expires_at = NULL,
                    updated_at = now()
                WHERE id IN (
                    SELECT id FROM jobs
                    WHERE status = 'RUNNING' AND lease_expires_at < now()
                    ORDER BY lease_expires_at
                    LIMIT :batch
                    FOR UPDATE SKIP LOCKED)
                RETURNING id, status, attempts, workflow_id, last_error
                """;
        List<Reaped> rows = jdbc.query(sql, new MapSqlParameterSource("batch", batch),
                (rs, i) -> new Reaped(rs.getObject("id", UUID.class), rs.getString("status"), rs.getInt("attempts"),
                        rs.getObject("workflow_id", UUID.class), rs.getString("last_error")));
        // Phase 1: audit + skip downstream for every buried job (job rows only).
        // Phase 2: settle each affected workflow, in sorted order. Job locks always come before workflow locks,
        // and workflows are locked in one global order, so two reapers can't deadlock each other.
        rows.sort(Comparator.comparing(Reaped::workflowId, Comparator.nullsLast(Comparator.<UUID>naturalOrder()))
                .thenComparing(Reaped::id));
        for (Reaped r : rows) {
            boolean dead = "DEAD".equals(r.status());
            lifecycle.recordJobEvent(r.id(), dead ? "DEAD" : "LEASE_EXPIRED", r.attempts(), null, r.detail());
            if (dead) {
                lifecycle.skipDownstream(r.id(), r.workflowId());
            }
        }
        rows.stream().filter(r -> "DEAD".equals(r.status())).map(Reaped::workflowId).distinct()
                .forEach(lifecycle::settle);
        return rows.size();
    }

    private static RowMapper<Outcome> outcomeMapper() {
        return (rs, i) -> new Outcome(rs.getString("status"), rs.getObject("workflow_id", UUID.class));
    }

    private static String truncate(String s, int max) {
        return s == null || s.length() <= max ? s : s.substring(0, max);
    }

    private RowMapper<Job> mapperFn() {
        return (rs, i) -> map(rs);
    }

    private Job map(ResultSet rs) throws SQLException {
        JsonNode payload;
        try {
            payload = mapper.readTree(rs.getString("payload"));
        } catch (JsonProcessingException e) {
            throw new SQLException("Bad payload JSON for job " + rs.getString("id"), e);
        }
        return new Job(
                rs.getObject("id", UUID.class),
                rs.getString("queue"),
                rs.getString("type"),
                payload,
                rs.getString("status"),
                ts(rs, "run_at"),
                rs.getInt("attempts"),
                rs.getInt("max_attempts"),
                rs.getString("locked_by"),
                ts(rs, "lease_expires_at"),
                rs.getString("last_error"),
                rs.getString("idempotency_key"),
                ts(rs, "created_at"),
                ts(rs, "updated_at"),
                ts(rs, "finished_at"),
                rs.getInt("priority"),
                rs.getInt("base_priority"),
                rs.getLong("fencing_token"),
                rs.getString("tenant_id"));
    }

    private static Instant ts(ResultSet rs, String col) throws SQLException {
        OffsetDateTime odt = rs.getObject(col, OffsetDateTime.class);
        return odt == null ? null : odt.toInstant();
    }
}
