package dev.ksree.scheduler.governance;

import java.math.BigDecimal;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Budget enforcement for AI workflows.
 * Tracks and limits tokens, dollar cost, LLM calls, and tool calls.
 */
@Service
public class BudgetService {

    public record BudgetView(
            UUID workflowId,
            int maxTokens,
            BigDecimal maxCostUsd,
            int maxLlmCalls,
            int maxToolCalls,
            int consumedTokens,
            BigDecimal consumedCostUsd,
            int consumedLlmCalls,
            int consumedToolCalls) {

        public boolean isExceeded() {
            return (consumedTokens > maxTokens)
                    || (consumedCostUsd.compareTo(maxCostUsd) > 0)
                    || (consumedLlmCalls > maxLlmCalls)
                    || (consumedToolCalls > maxToolCalls);
        }
    }

    public static class BudgetExceededException extends RuntimeException {
        public BudgetExceededException(String message) {
            super(message);
        }
    }

    private final NamedParameterJdbcTemplate jdbc;

    public BudgetService(NamedParameterJdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @Transactional
    public void setBudget(UUID workflowId, int maxTokens, double maxCostUsd, int maxLlmCalls, int maxToolCalls) {
        jdbc.update("""
                INSERT INTO workflow_budgets (workflow_id, max_tokens, max_cost_usd, max_llm_calls, max_tool_calls)
                VALUES (:wf, :maxTokens, :maxCost, :maxLlm, :maxTool)
                ON CONFLICT (workflow_id) DO UPDATE
                SET max_tokens = :maxTokens, max_cost_usd = :maxCost,
                    max_llm_calls = :maxLlm, max_tool_calls = :maxTool
                """, new MapSqlParameterSource()
                .addValue("wf", workflowId)
                .addValue("maxTokens", maxTokens)
                .addValue("maxCost", BigDecimal.valueOf(maxCostUsd))
                .addValue("maxLlm", maxLlmCalls)
                .addValue("maxTool", maxToolCalls));
    }

    /**
     * Pre-check whether an estimated spend would exceed the remaining workflow budget.
     * Prevents initiating calls that are guaranteed to exceed quota.
     */
    public void preCheckBudget(UUID workflowId, int estimatedTokens, double estimatedCostUsd) {
        if (workflowId == null) return;
        Optional<BudgetView> budgetOpt = getBudget(workflowId);
        if (budgetOpt.isEmpty()) return;

        BudgetView b = budgetOpt.get();
        if (b.consumedTokens() + estimatedTokens > b.maxTokens()
                || b.consumedCostUsd().add(BigDecimal.valueOf(estimatedCostUsd)).compareTo(b.maxCostUsd()) > 0
                || b.consumedLlmCalls() + 1 > b.maxLlmCalls()) {
            throw new BudgetExceededException("Pre-check: estimated spend would exceed budget for workflow " + workflowId);
        }
    }

    /**
     * Records LLM spend. Annotated with {@code noRollbackFor} so that if this spend blows the budget,
     * the actual usage increment is COMMITTED to Postgres rather than rolling back, preserving audit accuracy.
     */
    @Transactional(noRollbackFor = BudgetExceededException.class)
    public void recordLlmUsage(UUID workflowId, int tokens, double costUsd) {
        if (workflowId == null) return;
        jdbc.update("""
                INSERT INTO workflow_budgets (workflow_id, consumed_tokens, consumed_cost_usd, consumed_llm_calls)
                VALUES (:wf, :tokens, :cost, 1)
                ON CONFLICT (workflow_id) DO UPDATE
                SET consumed_tokens = workflow_budgets.consumed_tokens + :tokens,
                    consumed_cost_usd = workflow_budgets.consumed_cost_usd + :cost,
                    consumed_llm_calls = workflow_budgets.consumed_llm_calls + 1
                """, new MapSqlParameterSource()
                .addValue("wf", workflowId)
                .addValue("tokens", tokens)
                .addValue("cost", BigDecimal.valueOf(costUsd)));

        checkBudget(workflowId);
    }

    @Transactional(noRollbackFor = BudgetExceededException.class)
    public void recordToolCall(UUID workflowId) {
        if (workflowId == null) return;
        jdbc.update("""
                INSERT INTO workflow_budgets (workflow_id, consumed_tool_calls)
                VALUES (:wf, 1)
                ON CONFLICT (workflow_id) DO UPDATE
                SET consumed_tool_calls = workflow_budgets.consumed_tool_calls + 1
                """, new MapSqlParameterSource("wf", workflowId));

        checkBudget(workflowId);
    }

    public Optional<BudgetView> getBudget(UUID workflowId) {
        var p = new MapSqlParameterSource("wf", workflowId);
        return jdbc.query("""
                SELECT workflow_id, max_tokens, max_cost_usd, max_llm_calls, max_tool_calls,
                       consumed_tokens, consumed_cost_usd, consumed_llm_calls, consumed_tool_calls
                FROM workflow_budgets
                WHERE workflow_id = :wf
                """, p, (rs, i) -> new BudgetView(
                rs.getObject("workflow_id", UUID.class),
                rs.getInt("max_tokens"),
                rs.getBigDecimal("max_cost_usd"),
                rs.getInt("max_llm_calls"),
                rs.getInt("max_tool_calls"),
                rs.getInt("consumed_tokens"),
                rs.getBigDecimal("consumed_cost_usd"),
                rs.getInt("consumed_llm_calls"),
                rs.getInt("consumed_tool_calls"))).stream().findFirst();
    }

    private void checkBudget(UUID workflowId) {
        Optional<BudgetView> view = getBudget(workflowId);
        if (view.isPresent() && view.get().isExceeded()) {
            // Fail the workflow in the database so no further tasks run
            jdbc.update("UPDATE workflows SET status = 'FAILED', finished_at = now() WHERE id = :wf AND status IN ('RUNNING', 'WAITING')",
                    new MapSqlParameterSource("wf", workflowId));
            throw new BudgetExceededException("Budget exceeded for workflow " + workflowId);
        }
    }
}
