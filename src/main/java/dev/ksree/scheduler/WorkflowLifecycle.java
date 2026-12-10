package dev.ksree.scheduler;

import java.util.List;
import java.util.UUID;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * What happens to the rest of a workflow when one of its tasks ends: skip what can no longer run,
 * settle the workflow's final status, and write the audit events.
 * <p>
 * Every method is MANDATORY-transactional: it must join the transaction that changed the task, so a task's
 * new state, the skips it causes and the events describing them commit together or not at all.
 * <p>
 * Lock order everywhere is: job rows (ordered by id) first, the workflow row last. Locks are
 * FOR NO KEY UPDATE, not FOR UPDATE: job_events has foreign keys to jobs/workflows, and every event insert
 * takes a KEY SHARE lock on the referenced row. FOR UPDATE would conflict with that and could deadlock.
 */
@Component
public class WorkflowLifecycle {

    private final NamedParameterJdbcTemplate jdbc;
    private dev.ksree.scheduler.saga.SagaOrchestrator sagaOrchestrator;

    public WorkflowLifecycle(NamedParameterJdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @org.springframework.beans.factory.annotation.Autowired(required = false)
    public void setSagaOrchestrator(dev.ksree.scheduler.saga.SagaOrchestrator sagaOrchestrator) {
        this.sagaOrchestrator = sagaOrchestrator;
    }

    /** Audit event for a workflow task. Plain jobs (no workflow) are not audited. */
    @Transactional(propagation = Propagation.MANDATORY)
    public void recordJobEvent(UUID jobId, String type, Integer attempt, String workerId, String detail) {
        jdbc.update("""
                INSERT INTO job_events (workflow_id, job_id, event_type, attempt, worker_id, detail)
                SELECT workflow_id, id, CAST(:type AS text), CAST(:attempt AS int),
                       CAST(:workerId AS text), CAST(:detail AS text)
                FROM jobs
                WHERE id = :id AND workflow_id IS NOT NULL
                """, new MapSqlParameterSource()
                .addValue("id", jobId).addValue("type", type).addValue("attempt", attempt)
                .addValue("workerId", workerId).addValue("detail", detail));
    }

    /**
     * A task just reached DEAD: mark everything that can no longer run as SKIPPED.
     * Only BLOCKED (or, for FAIL_FAST, PENDING) rows are touched, so SUCCEEDED and RUNNING tasks are never
     * modified, and a SKIPPED row is never BLOCKED again, so the unblock step can't revive it.
     * Idempotent: a repeat finds nothing left to skip. Does NOT settle; call {@link #settle} afterwards.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public void skipDownstream(UUID deadJobId, UUID workflowId) {
        if (workflowId == null) {
            return;
        }
        String policy = jdbc.queryForObject("SELECT failure_policy FROM workflows WHERE id = :wf",
                new MapSqlParameterSource("wf", workflowId), String.class);
        String key = jdbc.queryForObject("SELECT task_key FROM jobs WHERE id = :id",
                new MapSqlParameterSource("id", deadJobId), String.class);

        boolean failFast = "FAIL_FAST".equals(policy);
        String reason = failFast
                ? "fail-fast: task '" + key + "' reached DEAD"
                : "upstream task '" + key + "' reached DEAD";
        var p = new MapSqlParameterSource()
                .addValue("dead", deadJobId).addValue("wf", workflowId).addValue("reason", reason);

        // Lock the rows first (ordered by id), then update them in a second statement.
        // Same two-step pattern as unblockChildren: it keeps lock order identical across transactions.
        jdbc.queryForList(failFast ? LOCK_ALL_NOT_STARTED : LOCK_DESCENDANTS, p, UUID.class);
        jdbc.update(failFast ? SKIP_ALL_NOT_STARTED : SKIP_DESCENDANTS, p);
    }

    /**
     * Give the workflow its final status once nothing is left that could still run.
     * The workflow row is locked first so that two last-finishing tasks can't each see the other as unfinished
     * (the same READ COMMITTED race as unblocking). Terminal workflows, including CANCELLED, are never changed,
     * which also makes duplicate calls harmless.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public void settle(UUID workflowId) {
        if (workflowId == null) {
            return;
        }
        var p = new MapSqlParameterSource("wf", workflowId);
        jdbc.queryForList("SELECT id FROM workflows WHERE id = :wf FOR NO KEY UPDATE", p, UUID.class);
        List<String> statuses = jdbc.query("""
                WITH settled AS (
                    UPDATE workflows w
                    SET status = CASE WHEN EXISTS (SELECT 1 FROM jobs j WHERE j.workflow_id = w.id AND j.status = 'DEAD')
                                      THEN 'FAILED' ELSE 'SUCCEEDED' END,
                        finished_at = now()
                    WHERE w.id = :wf
                      AND w.status IN ('RUNNING', 'WAITING')
                      AND NOT EXISTS (SELECT 1 FROM jobs j WHERE j.workflow_id = w.id
                                      AND j.status IN ('BLOCKED', 'PENDING', 'RUNNING'))
                    RETURNING w.id, w.status
                ),
                audit AS (
                    INSERT INTO job_events (workflow_id, event_type)
                    SELECT id, 'WORKFLOW_' || status FROM settled
                )
                SELECT status FROM settled
                """, p, (rs, i) -> rs.getString("status"));

        if (!statuses.isEmpty() && "FAILED".equals(statuses.get(0))) {
            if (sagaOrchestrator != null) {
                sagaOrchestrator.compensate(workflowId);
            }
        }
    }

    private static final String LOCK_DESCENDANTS = """
            WITH RECURSIVE descendants AS (
                SELECT job_id FROM task_dependencies WHERE depends_on_job_id = :dead
                UNION
                SELECT d.job_id FROM task_dependencies d JOIN descendants x ON d.depends_on_job_id = x.job_id
            )
            SELECT id FROM jobs
            WHERE status = 'BLOCKED' AND id IN (SELECT job_id FROM descendants)
            ORDER BY id
            FOR NO KEY UPDATE
            """;

    private static final String SKIP_DESCENDANTS = """
            WITH RECURSIVE descendants AS (
                SELECT job_id FROM task_dependencies WHERE depends_on_job_id = :dead
                UNION
                SELECT d.job_id FROM task_dependencies d JOIN descendants x ON d.depends_on_job_id = x.job_id
            ),
            skipped AS (
                UPDATE jobs
                SET status = 'SKIPPED', finished_at = now(), updated_at = now(), last_error = CAST(:reason AS text)
                WHERE status = 'BLOCKED' AND id IN (SELECT job_id FROM descendants)
                RETURNING id, workflow_id
            )
            INSERT INTO job_events (workflow_id, job_id, event_type, detail)
            SELECT workflow_id, id, 'SKIPPED', CAST(:reason AS text) FROM skipped
            """;

    private static final String LOCK_ALL_NOT_STARTED = """
            SELECT id FROM jobs
            WHERE workflow_id = :wf AND status IN ('BLOCKED', 'PENDING')
            ORDER BY id
            FOR NO KEY UPDATE
            """;

    private static final String SKIP_ALL_NOT_STARTED = """
            WITH skipped AS (
                UPDATE jobs
                SET status = 'SKIPPED', finished_at = now(), updated_at = now(), last_error = CAST(:reason AS text)
                WHERE workflow_id = :wf AND status IN ('BLOCKED', 'PENDING')
                RETURNING id, workflow_id
            )
            INSERT INTO job_events (workflow_id, job_id, event_type, detail)
            SELECT workflow_id, id, 'SKIPPED', CAST(:reason AS text) FROM skipped
            """;
}
