package dev.ksree.scheduler.saga;

import java.time.Instant;
import java.util.UUID;

/**
 * One row in {@code saga_steps}.
 *
 * <p>{@code stepOrder} defines the forward execution order of tasks in the workflow.
 * Compensation runs in reverse: highest {@code stepOrder} first.
 *
 * <p>Status transitions:
 * <pre>
 *   PENDING → COMPLETED               (task succeeded; forward step done)
 *   COMPLETED → COMPENSATING          (saga orchestrator triggered undo)
 *   COMPENSATING → COMPENSATED        (undo confirmed)
 *   COMPENSATING → COMP_FAILED        (undo exhausted maxCompAttempts)
 * </pre>
 */
public record SagaStep(
        UUID id,
        UUID workflowId,
        UUID jobId,
        int stepOrder,
        String compensationType,
        String status,
        int attempts,
        int maxCompAttempts,
        String lastError,
        Instant createdAt,
        Instant updatedAt) {

    public boolean isCompensatable() {
        return "COMPLETED".equals(status);
    }

    public boolean compensationExhausted() {
        return attempts >= maxCompAttempts;
    }
}
