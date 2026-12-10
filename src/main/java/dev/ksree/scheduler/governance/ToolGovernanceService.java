package dev.ksree.scheduler.governance;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.Collections;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Governs tool execution: checks allowlists, role permissions, and records audit logs.
 */
@Service
public class ToolGovernanceService {

    private final NamedParameterJdbcTemplate jdbc;
    // Role -> Allowed Tool names
    private final Map<String, Set<String>> roleAllowlists = new ConcurrentHashMap<>();

    public ToolGovernanceService(NamedParameterJdbcTemplate jdbc) {
        this.jdbc = jdbc;
        // Default allowlist
        roleAllowlists.put("worker", Set.of("calculator", "search", "database_query"));
        roleAllowlists.put("admin", Set.of("calculator", "search", "database_query", "delete_record", "deploy"));
    }

    public void setRoleAllowlist(String role, Set<String> tools) {
        roleAllowlists.put(role, tools);
    }

    public boolean isToolAllowed(String role, String toolName) {
        Set<String> allowed = roleAllowlists.getOrDefault(role, Collections.emptySet());
        return allowed.contains(toolName);
    }

    @Transactional
    public void recordToolAudit(UUID jobId, UUID workflowId, String toolName,
                                JsonNode arguments, JsonNode result, String status, String approvedBy) {
        jdbc.update("""
                INSERT INTO tool_audit_log (job_id, workflow_id, tool_name, arguments, result, status, approved_by)
                VALUES (:job, :wf, :tool, CAST(:args AS jsonb), CAST(:res AS jsonb), :status, :approver)
                """, new MapSqlParameterSource()
                .addValue("job", jobId)
                .addValue("wf", workflowId)
                .addValue("tool", toolName)
                .addValue("args", arguments == null ? "{}" : arguments.toString())
                .addValue("res", result == null ? "{}" : result.toString())
                .addValue("status", status)
                .addValue("approver", approvedBy));
    }
}
