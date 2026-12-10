package dev.ksree.scheduler.governance;

import com.fasterxml.jackson.databind.JsonNode;
import dev.ksree.scheduler.WorkflowLifecycle;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Manages Human-In-The-Loop approval gates for sensitive AI actions.
 */
@Service
public class ApprovalService {

    public record ApprovalRequest(
            UUID id,
            UUID workflowId,
            UUID jobId,
            String actionName,
            String status,
            String decidedBy,
            Instant decidedAt,
            Instant createdAt) {}

    private final NamedParameterJdbcTemplate jdbc;
    private final WorkflowLifecycle lifecycle;

    public ApprovalService(NamedParameterJdbcTemplate jdbc, WorkflowLifecycle lifecycle) {
        this.jdbc = jdbc;
        this.lifecycle = lifecycle;
    }

    @Transactional
    public UUID requestApproval(UUID workflowId, UUID jobId, String actionName, JsonNode arguments) {
        // 1. Pause workflow status to WAITING
        jdbc.update("UPDATE workflows SET status = 'WAITING' WHERE id = :wf AND status = 'RUNNING'",
                new MapSqlParameterSource("wf", workflowId));

        // 2. Block the job so workers will not execute it while awaiting approval
        jdbc.update("UPDATE jobs SET status = 'BLOCKED', locked_by = NULL, lease_expires_at = NULL WHERE id = :job",
                new MapSqlParameterSource("job", jobId));

        return jdbc.queryForObject("""
                INSERT INTO approvals (workflow_id, job_id, action_name, arguments, status)
                VALUES (:wf, :job, :action, CAST(:args AS jsonb), 'PENDING')
                ON CONFLICT (job_id) DO UPDATE SET action_name = :action, status = 'PENDING'
                RETURNING id
                """, new MapSqlParameterSource()
                .addValue("wf", workflowId)
                .addValue("job", jobId)
                .addValue("action", actionName)
                .addValue("args", arguments == null ? "{}" : arguments.toString()), UUID.class);
    }

    @Transactional
    public boolean approve(UUID jobId, String decider) {
        int updated = jdbc.update("""
                UPDATE approvals
                SET status = 'APPROVED', decided_by = :decider, decided_at = now()
                WHERE job_id = :job AND status = 'PENDING'
                """, new MapSqlParameterSource("job", jobId).addValue("decider", decider));
        if (updated > 0) {
            // Unblock job back to PENDING so worker pool can claim and run it
            jdbc.update("UPDATE jobs SET status = 'PENDING', run_at = now() WHERE id = :job",
                    new MapSqlParameterSource("job", jobId));

            // Resume workflow back to RUNNING if no other pending approvals
            jdbc.update("""
                    UPDATE workflows w
                    SET status = 'RUNNING'
                    WHERE id = (SELECT workflow_id FROM approvals WHERE job_id = :job)
                      AND NOT EXISTS (SELECT 1 FROM approvals a WHERE a.workflow_id = w.id AND a.status = 'PENDING')
                    """, new MapSqlParameterSource("job", jobId));
            return true;
        }
        return false;
    }

    @Transactional
    public boolean reject(UUID jobId, String decider, String reason) {
        int updated = jdbc.update("""
                UPDATE approvals
                SET status = 'REJECTED', decided_by = :decider, decided_at = now()
                WHERE job_id = :job AND status = 'PENDING'
                """, new MapSqlParameterSource("job", jobId).addValue("decider", decider));
        if (updated > 0) {
            String err = "Rejected by " + decider + ": " + (reason == null ? "operation rejected" : reason);
            // Mark job DEAD
            jdbc.update("""
                    UPDATE jobs
                    SET status = 'DEAD', finished_at = now(), last_error = :err
                    WHERE id = :job
                    """, new MapSqlParameterSource().addValue("job", jobId).addValue("err", err));

            UUID wfId = jdbc.queryForObject("SELECT workflow_id FROM approvals WHERE job_id = :job",
                    new MapSqlParameterSource("job", jobId), UUID.class);
            if (wfId != null) {
                lifecycle.skipDownstream(jobId, wfId);
                lifecycle.settle(wfId);
            }
            return true;
        }
        return false;
    }

    public boolean reject(UUID jobId, String decider) {
        return reject(jobId, decider, "operation rejected");
    }

    public Optional<ApprovalRequest> findByJobId(UUID jobId) {
        return jdbc.query("""
                SELECT id, workflow_id, job_id, action_name, status, decided_by, decided_at, created_at
                FROM approvals
                WHERE job_id = :job
                """, new MapSqlParameterSource("job", jobId), (rs, i) -> map(rs)).stream().findFirst();
    }

    public List<ApprovalRequest> listPending() {
        return jdbc.query("""
                SELECT id, workflow_id, job_id, action_name, status, decided_by, decided_at, created_at
                FROM approvals
                WHERE status = 'PENDING'
                ORDER BY created_at
                """, (rs, i) -> map(rs));
    }

    private static ApprovalRequest map(java.sql.ResultSet rs) throws java.sql.SQLException {
        OffsetDateTime decided = rs.getObject("decided_at", OffsetDateTime.class);
        OffsetDateTime created = rs.getObject("created_at", OffsetDateTime.class);
        return new ApprovalRequest(
                rs.getObject("id", UUID.class),
                rs.getObject("workflow_id", UUID.class),
                rs.getObject("job_id", UUID.class),
                rs.getString("action_name"),
                rs.getString("status"),
                rs.getString("decided_by"),
                decided == null ? null : decided.toInstant(),
                created == null ? null : created.toInstant());
    }
}
