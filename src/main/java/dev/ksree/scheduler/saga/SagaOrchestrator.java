package dev.ksree.scheduler.saga;

import dev.ksree.scheduler.outbox.OutboxRepository;
import java.util.List;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Saga orchestrator — drives compensation when a workflow fails.
 *
 * <h3>How it works</h3>
 * <ol>
 *   <li>Find all COMPLETED saga steps for the failed workflow, in reverse {@code step_order}.
 *   <li>For each step, atomically transition it to COMPENSATING inside a transaction
 *       (joins the caller's transaction when triggered by {@code WorkflowLifecycle.settle()},
 *       or starts a per-step transaction when invoked standalone).
 *   <li>Insert a {@code saga.compensate} outbox event in the same transaction.
 *       The outbox publisher forwards it to Kafka; a compensation consumer executes the undo.
 *   <li>If {@code beginCompensation} returns -1, another orchestrator already claimed the step —
 *       skip it safely.
 * </ol>
 *
 * <h3>Concurrency</h3>
 * Multiple orchestrators can call {@link #compensate} concurrently for the same workflow.
 * {@code beginCompensation} uses an atomic status-gated UPDATE; only one succeeds per step.
 *
 * <h3>Retry policy</h3>
 * Compensation consumers call {@link SagaRepository#markCompFailed} on failure.
 * That rolls the step back to COMPLETED so this orchestrator will re-dispatch on next invocation.
 * After {@code maxCompAttempts}, the step becomes COMP_FAILED and is not retried.
 */
@Component
public class SagaOrchestrator {

    private static final Logger log = LoggerFactory.getLogger(SagaOrchestrator.class);

    private final SagaRepository saga;
    private final OutboxRepository outbox;
    private final TransactionTemplate tx;

    public SagaOrchestrator(SagaRepository saga, OutboxRepository outbox, TransactionTemplate tx) {
        this.saga = saga;
        this.outbox = outbox;
        this.tx = tx;
    }

    /**
     * Trigger compensation for a failed workflow.
     * Idempotent: safe to call multiple times for the same workflowId.
     *
     * @param workflowId the failed workflow
     */
    public void compensate(UUID workflowId) {
        List<SagaStep> steps = saga.findCompensatable(workflowId);
        if (steps.isEmpty()) {
            log.debug("saga: no compensatable steps for workflow {}", workflowId);
            return;
        }

        log.info("saga: compensating {} step(s) for workflow {} (reverse order)", steps.size(), workflowId);

        for (SagaStep step : steps) {
            // Each step gets its own transaction so a failure on one step doesn't block others.
            tx.executeWithoutResult(status -> {
                int attempt = saga.beginCompensation(step.id());
                if (attempt < 0) {
                    // Another orchestrator already claimed this step — skip.
                    log.debug("saga: step {} already claimed for compensation, skipping", step.id());
                    return;
                }
                // Emit the compensation event inside the same transaction.
                String payload = buildPayload(step, attempt);
                outbox.insertEvent("saga.compensate", payload);
                log.info("saga: dispatched compensation for step {} (type={}, attempt={})",
                        step.id(), step.compensationType(), attempt);
            });
        }
    }

    /**
     * Re-dispatch compensation for any FAILED workflows whose steps rolled back to COMPLETED
     * after a transient consumer failure and have remaining attempts.
     *
     * @return number of workflows re-dispatched
     */
    public int retryPendingCompensations() {
        List<UUID> workflowIds = saga.findRetryableWorkflows(100);
        for (UUID wfId : workflowIds) {
            compensate(wfId);
        }
        return workflowIds.size();
    }

    // -------------------------------------------------------------------------
    // Helper
    // -------------------------------------------------------------------------

    private static String buildPayload(SagaStep step, int attempt) {
        return String.format(
                "{\"stepId\":\"%s\",\"workflowId\":\"%s\",\"jobId\":\"%s\","
                + "\"compensationType\":\"%s\",\"attempt\":%d}",
                step.id(), step.workflowId(), step.jobId(),
                step.compensationType(), attempt);
    }
}
