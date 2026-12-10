package dev.ksree.scheduler.saga;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * Data-access layer for saga step state.
 *
 * <h3>Write rules</h3>
 * <ul>
 *   <li>{@link #register} — called inside the same transaction that creates the workflow task.
 *   <li>{@link #markCompleted} — called inside the same transaction as {@code complete()}.
 *   <li>{@link #beginCompensation} and {@link #markCompensated} / {@link #markCompFailed}
 *       — called by the orchestrator and compensation consumer respectively.
 * </ul>
 */
@Repository
public class SagaRepository {

    private final NamedParameterJdbcTemplate jdbc;

    public SagaRepository(NamedParameterJdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    // -------------------------------------------------------------------------
    // Registration — called inside the workflow-creation transaction
    // -------------------------------------------------------------------------

    /**
     * Register a step. Must be called inside the caller's transaction (Propagation.MANDATORY).
     * {@code stepOrder} should reflect the topological position of the task (0 = first root).
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public UUID register(UUID workflowId, UUID jobId, int stepOrder,
                         String compensationType, int maxCompAttempts) {
        return jdbc.queryForObject("""
                INSERT INTO saga_steps (workflow_id, job_id, step_order, compensation_type, max_comp_attempts)
                VALUES (:wf, :job, :order, :type, :maxAttempts)
                ON CONFLICT (workflow_id, job_id) DO NOTHING
                RETURNING id
                """,
                new MapSqlParameterSource()
                        .addValue("wf", workflowId)
                        .addValue("job", jobId)
                        .addValue("order", stepOrder)
                        .addValue("type", compensationType)
                        .addValue("maxAttempts", maxCompAttempts),
                UUID.class);
    }

    // -------------------------------------------------------------------------
    // Forward path — called inside the job-completion transaction
    // -------------------------------------------------------------------------

    /**
     * Mark the step COMPLETED. Must join the caller's transaction (Propagation.MANDATORY).
     * No-ops if the step doesn't exist (plain jobs with no saga registration are unaffected).
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public void markCompleted(UUID jobId) {
        jdbc.update("""
                UPDATE saga_steps
                SET status = 'COMPLETED', updated_at = now()
                WHERE job_id = :job AND status = 'PENDING'
                """,
                new MapSqlParameterSource("job", jobId));
    }

    // -------------------------------------------------------------------------
    // Compensation path — called by SagaOrchestrator and compensation consumer
    // -------------------------------------------------------------------------

    /**
     * Return all COMPLETED steps for the workflow in REVERSE step_order (highest first).
     * These are the steps eligible for compensation.
     */
    public List<SagaStep> findCompensatable(UUID workflowId) {
        return jdbc.query("""
                SELECT id, workflow_id, job_id, step_order, compensation_type,
                       status, attempts, max_comp_attempts, last_error, created_at, updated_at
                FROM   saga_steps
                WHERE  workflow_id = :wf
                  AND  status = 'COMPLETED'
                ORDER  BY step_order DESC
                """,
                new MapSqlParameterSource("wf", workflowId),
                (rs, i) -> map(rs));
    }

    /**
     * Atomically transition a COMPLETED step to COMPENSATING and bump its attempt counter.
     * Returns the step's new attempt count, or -1 if the step was not in COMPLETED state
     * (another orchestrator beat us to it, or it was already in flight — safe to ignore).
     * Uses default REQUIRED propagation: joins the orchestrator's transaction when called with
     * outbox insertion, or starts its own transaction when invoked directly.
     */
    @Transactional
    public int beginCompensation(UUID stepId) {
        List<Integer> rows = jdbc.query("""
                UPDATE saga_steps
                SET status = 'COMPENSATING', attempts = attempts + 1, updated_at = now()
                WHERE id = :id AND status = 'COMPLETED'
                RETURNING attempts
                """,
                new MapSqlParameterSource("id", stepId),
                (rs, i) -> rs.getInt("attempts"));
        return rows.isEmpty() ? -1 : rows.get(0);
    }

    /**
     * Mark a step COMPENSATED — idempotent; a second call finds status = 'COMPENSATED' and no-ops.
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void markCompensated(UUID stepId) {
        jdbc.update("""
                UPDATE saga_steps
                SET status = 'COMPENSATED', updated_at = now()
                WHERE id = :id AND status = 'COMPENSATING'
                """,
                new MapSqlParameterSource("id", stepId));
    }

    /**
     * Record a compensation failure. If attempts &gt;= maxCompAttempts, sets status to COMP_FAILED.
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void markCompFailed(UUID stepId, String error) {
        jdbc.update("""
                UPDATE saga_steps
                SET last_error  = :error,
                    status      = CASE WHEN attempts >= max_comp_attempts THEN 'COMP_FAILED'
                                       ELSE 'COMPLETED' END,
                    updated_at  = now()
                WHERE id = :id AND status = 'COMPENSATING'
                """,
                new MapSqlParameterSource()
                        .addValue("id", stepId)
                        .addValue("error", error == null ? "unknown" : error.substring(0, Math.min(error.length(), 2000))));
    }

    /**
     * Return IDs of FAILED workflows that have COMPLETED saga steps eligible for compensation
     * retry (at least one failed attempt and still below {@code max_comp_attempts}).
     */
    public List<UUID> findRetryableWorkflows(int limit) {
        return jdbc.queryForList("""
                SELECT DISTINCT s.workflow_id
                FROM   saga_steps s
                JOIN   workflows w ON w.id = s.workflow_id
                WHERE  w.status = 'FAILED'
                  AND  s.status = 'COMPLETED'
                  AND  s.attempts > 0
                  AND  s.attempts < s.max_comp_attempts
                LIMIT  :limit
                """,
                new MapSqlParameterSource("limit", limit),
                UUID.class);
    }

    /** Read all steps for a workflow (any status). Used for testing and diagnostics. */
    public List<SagaStep> findAll(UUID workflowId) {
        return jdbc.query("""
                SELECT id, workflow_id, job_id, step_order, compensation_type,
                       status, attempts, max_comp_attempts, last_error, created_at, updated_at
                FROM   saga_steps
                WHERE  workflow_id = :wf
                ORDER  BY step_order
                """,
                new MapSqlParameterSource("wf", workflowId),
                (rs, i) -> map(rs));
    }

    // -------------------------------------------------------------------------
    // Helper
    // -------------------------------------------------------------------------

    private static SagaStep map(java.sql.ResultSet rs) throws java.sql.SQLException {
        OffsetDateTime created = rs.getObject("created_at", OffsetDateTime.class);
        OffsetDateTime updated = rs.getObject("updated_at", OffsetDateTime.class);
        return new SagaStep(
                rs.getObject("id", UUID.class),
                rs.getObject("workflow_id", UUID.class),
                rs.getObject("job_id", UUID.class),
                rs.getInt("step_order"),
                rs.getString("compensation_type"),
                rs.getString("status"),
                rs.getInt("attempts"),
                rs.getInt("max_comp_attempts"),
                rs.getString("last_error"),
                created == null ? null : created.toInstant(),
                updated == null ? null : updated.toInstant());
    }
}
