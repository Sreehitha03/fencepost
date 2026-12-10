package dev.ksree.scheduler;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.ksree.scheduler.governance.ApprovalService;
import dev.ksree.scheduler.governance.ApprovalService.ApprovalRequest;
import dev.ksree.scheduler.governance.BudgetService;
import dev.ksree.scheduler.governance.BudgetService.BudgetExceededException;
import dev.ksree.scheduler.governance.BudgetService.BudgetView;
import dev.ksree.scheduler.governance.ModelRouter;
import dev.ksree.scheduler.governance.ModelRouter.Complexity;
import dev.ksree.scheduler.governance.ModelRouter.RouteDecision;
import dev.ksree.scheduler.governance.ToolGovernanceService;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

class GovernanceTest extends PostgresTestBase {

    @Autowired BudgetService budgetService;
    @Autowired ToolGovernanceService toolService;
    @Autowired ApprovalService approvalService;
    @Autowired ModelRouter modelRouter;
    @Autowired WorkflowRepository workflows;
    @Autowired ObjectMapper mapper;

    @Test
    void budgetEnforcementLimitsTokenAndCostUsage() {
        UUID wf = workflows.create("budget-wf", List.of(new WorkflowRepository.TaskSpec("t1", "echo", null, 1)), List.of());

        // Set budget: max 1000 tokens, $0.10, 2 LLM calls, 5 tool calls
        budgetService.setBudget(wf, 1000, 0.10, 2, 5);

        // First call: 400 tokens, $0.02 -> ok
        budgetService.recordLlmUsage(wf, 400, 0.02);
        BudgetView view = budgetService.getBudget(wf).orElseThrow();
        assertThat(view.consumedTokens()).isEqualTo(400);
        assertThat(view.consumedLlmCalls()).isEqualTo(1);
        assertThat(view.isExceeded()).isFalse();

        // Second call: 500 tokens, $0.03 -> ok
        budgetService.recordLlmUsage(wf, 500, 0.03);

        // Third call: exceeds call limit (3 > 2) and token limit (1100 > 1000)
        assertThatThrownBy(() -> budgetService.recordLlmUsage(wf, 200, 0.01))
                .isInstanceOf(BudgetExceededException.class)
                .hasMessageContaining("Budget exceeded");

        // Verify: usage was COMMITTED to Postgres and NOT rolled back!
        BudgetView afterBlow = budgetService.getBudget(wf).orElseThrow();
        assertThat(afterBlow.consumedTokens()).isEqualTo(1100);
        assertThat(afterBlow.consumedLlmCalls()).isEqualTo(3);

        // Verify workflow was actually marked FAILED in Postgres
        String wfStatus = jdbc.queryForObject("SELECT status FROM workflows WHERE id = ?", String.class, wf);
        assertThat(wfStatus).isEqualTo("FAILED");

        // Pre-check verification
        assertThatThrownBy(() -> budgetService.preCheckBudget(wf, 50, 0.01))
                .isInstanceOf(BudgetExceededException.class)
                .hasMessageContaining("Pre-check");
    }

    @Test
    void toolAllowlistAndAuditLog() {
        UUID id = repo.submit("default", "echo", null, null, 1);

        assertThat(toolService.isToolAllowed("worker", "calculator")).isTrue();
        assertThat(toolService.isToolAllowed("worker", "delete_record")).isFalse();
        assertThat(toolService.isToolAllowed("admin", "delete_record")).isTrue();

        // Audit logging
        toolService.recordToolAudit(
                id,
                null,
                "calculator",
                mapper.createObjectNode().put("expr", "2+2"),
                mapper.createObjectNode().put("res", 4),
                "EXECUTED",
                "system");

        Integer auditCount = jdbc.queryForObject("SELECT count(*) FROM tool_audit_log WHERE job_id = ?",
                Integer.class, id);
        assertThat(auditCount).isEqualTo(1);
    }

    @Test
    void humanInTheLoopApprovalPausesAndResumesWorkflow() {
        UUID wf = workflows.create("hitl-wf", List.of(new WorkflowRepository.TaskSpec("t1", "echo", null, 1)), List.of());
        UUID jobId = jdbc.queryForObject("SELECT id FROM jobs WHERE workflow_id = ?", UUID.class, wf);

        // Workflow starts RUNNING
        assertThat(jdbc.queryForObject("SELECT status FROM workflows WHERE id = ?", String.class, wf))
                .isEqualTo("RUNNING");

        // Request approval for sensitive operation -> pauses workflow to WAITING
        UUID approvalId = approvalService.requestApproval(wf, jobId, "deploy_service",
                mapper.createObjectNode().put("target", "prod"));
        assertThat(approvalId).isNotNull();

        assertThat(jdbc.queryForObject("SELECT status FROM workflows WHERE id = ?", String.class, wf))
                .isEqualTo("WAITING");

        List<ApprovalRequest> pending = approvalService.listPending();
        assertThat(pending).hasSize(1);
        assertThat(pending.get(0).jobId()).isEqualTo(jobId);
        assertThat(pending.get(0).actionName()).isEqualTo("deploy_service");

        // Operator approves -> workflow resumes to RUNNING
        boolean approved = approvalService.approve(jobId, "alice@example.com");
        assertThat(approved).isTrue();

        assertThat(jdbc.queryForObject("SELECT status FROM workflows WHERE id = ?", String.class, wf))
                .isEqualTo("RUNNING");
        assertThat(approvalService.findByJobId(jobId).orElseThrow().status()).isEqualTo("APPROVED");
    }

    @Test
    void humanInTheLoopApprovalRejectionFailsJobAndWorkflow() {
        UUID wf = workflows.create("hitl-reject-wf", List.of(new WorkflowRepository.TaskSpec("t1", "echo", null, 1)), List.of());
        UUID jobId = jdbc.queryForObject("SELECT id FROM jobs WHERE workflow_id = ?", UUID.class, wf);

        approvalService.requestApproval(wf, jobId, "drop_table", mapper.createObjectNode());

        // Operator rejects
        boolean rejected = approvalService.reject(jobId, "security-team", "Policy violation");
        assertThat(rejected).isTrue();

        // Job must be DEAD, approval REJECTED, workflow FAILED
        assertThat(jdbc.queryForObject("SELECT status FROM jobs WHERE id = ?", String.class, jobId)).isEqualTo("DEAD");
        assertThat(jdbc.queryForObject("SELECT status FROM workflows WHERE id = ?", String.class, wf)).isEqualTo("FAILED");
        assertThat(approvalService.findByJobId(jobId).orElseThrow().status()).isEqualTo("REJECTED");
    }

    @Test
    void modelRouterSelectsAppropriateModelBasedOnComplexityAndCost() {
        RouteDecision cheap = modelRouter.route(Complexity.LOW, 1000, 0.005);
        assertThat(cheap.model()).isEqualTo("gemini-1.5-flash");
        assertThat(cheap.estimatedCostUsd()).isEqualTo(0.0001);

        RouteDecision medium = modelRouter.route(Complexity.MEDIUM, 1000, 0.02);
        assertThat(medium.model()).isEqualTo("claude-3-5-sonnet");
        assertThat(medium.estimatedCostUsd()).isEqualTo(0.003);

        RouteDecision complex = modelRouter.route(Complexity.HIGH, 1000, 0.10);
        assertThat(complex.model()).isEqualTo("gpt-4o");
        assertThat(complex.estimatedCostUsd()).isEqualTo(0.015);
    }

    @Test
    void modelRouterScalesCostByEstimatedTokenCount() {
        // 10,000 tokens: gpt-4o costs $0.150 and claude-3-5-sonnet costs $0.030, so both exceed $0.02;
        // gemini-1.5-flash costs $0.001 and fits.
        RouteDecision downgraded = modelRouter.route(Complexity.HIGH, 10_000, 0.02);
        assertThat(downgraded.model()).isEqualTo("gemini-1.5-flash");
        assertThat(downgraded.estimatedCostUsd()).isEqualTo(0.001);

        // At 10,000 tokens, even gemini-1.5-flash ($0.001) exceeds a $0.0005 budget.
        assertThatThrownBy(() -> modelRouter.route(Complexity.LOW, 10_000, 0.0005))
                .isInstanceOf(BudgetExceededException.class)
                .hasMessageContaining("No model available within budget cap");
    }

    @Test
    void modelRouterThrowsWhenBudgetInsufficient() {
        assertThatThrownBy(() -> modelRouter.route(Complexity.LOW, 1000, 0.00001))
                .isInstanceOf(BudgetExceededException.class)
                .hasMessageContaining("No model available within budget cap");
    }
}
