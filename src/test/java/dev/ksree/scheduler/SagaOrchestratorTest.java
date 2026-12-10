package dev.ksree.scheduler;

import static org.assertj.core.api.Assertions.assertThat;

import dev.ksree.scheduler.DagValidator.Edge;
import dev.ksree.scheduler.WorkflowRepository.TaskSpec;
import dev.ksree.scheduler.outbox.KafkaSender;
import dev.ksree.scheduler.outbox.OutboxPublisher;
import dev.ksree.scheduler.outbox.OutboxRepository;
import dev.ksree.scheduler.saga.SagaOrchestrator;
import dev.ksree.scheduler.saga.SagaRepository;
import dev.ksree.scheduler.saga.SagaRetrySweeper;
import dev.ksree.scheduler.saga.SagaStep;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Integration tests for saga compensation.
 *
 * <h3>Strategy</h3>
 * Tests use {@link SagaRepository#register} to attach compensation metadata to workflow tasks,
 * then drive the workflow through success/failure using the same helpers as {@link WorkflowTest}.
 * The {@link SagaOrchestrator} is called explicitly (or triggered via {@link JobRepository#fail})
 * and the outbox is drained with a recording {@link KafkaSender} stub.
 */
class SagaOrchestratorTest extends PostgresTestBase {

    @Autowired WorkflowRepository workflows;
    @Autowired SagaRepository sagaRepo;
    @Autowired SagaOrchestrator orchestrator;
    @Autowired OutboxRepository outbox;
    @Autowired TransactionTemplate tx;

    @BeforeEach
    void cleanOutbox() {
        super.clean();
    }

    // -------------------------------------------------------------------------
    // Helper: register a saga step for a job inside a transaction
    // -------------------------------------------------------------------------

    private void register(UUID workflowId, UUID jobId, int stepOrder, String compType) {
        tx.executeWithoutResult(s -> sagaRepo.register(workflowId, jobId, stepOrder, compType, 3));
    }

    private UUID jobId(UUID wf, String key) {
        return jdbc.queryForObject(
                "SELECT id FROM jobs WHERE workflow_id = ? AND task_key = ?", UUID.class, wf, key);
    }

    private void markRunning(UUID jobId) {
        jdbc.update("UPDATE jobs SET status='RUNNING', locked_by='w1', attempts=1, fencing_token=1, "
                + "lease_expires_at=now()+interval'30s' WHERE id=?", jobId);
    }

    // -------------------------------------------------------------------------
    // Test 1: steps are compensated in reverse step_order
    // -------------------------------------------------------------------------

    @Test
    void compensates_in_reverse_step_order() {
        // 3-step linear chain: a → b → c
        UUID wf = workflows.create("saga-reverse",
                List.of(new TaskSpec("a","echo",null,1),
                        new TaskSpec("b","echo",null,1),
                        new TaskSpec("c","echo",null,1)),
                List.of(new Edge("a","b"), new Edge("b","c")));

        UUID aId = jobId(wf, "a");
        UUID bId = jobId(wf, "b");
        UUID cId = jobId(wf, "c");

        register(wf, aId, 0, "undo-a");
        register(wf, bId, 1, "undo-b");
        register(wf, cId, 2, "undo-c");

        // Run a and b to success; c never starts (stays BLOCKED then SKIPPED when b dies).
        markRunning(aId);
        tx.executeWithoutResult(s -> { repo.complete(aId,"w1",1); });
        UUID bId2 = jobId(wf,"b"); // re-fetch after unblock
        markRunning(bId2);
        tx.executeWithoutResult(s -> { sagaRepo.markCompleted(bId2); }); // simulate complete marking
        tx.executeWithoutResult(s -> {
            sagaRepo.markCompleted(aId); // ensure step a is COMPLETED
        });

        // Trigger compensation manually for the workflow.
        // Only steps that are COMPLETED should be compensated (c is PENDING/BLOCKED — skipped).
        orchestrator.compensate(wf);

        // Drain the outbox and collect compensation types in dispatch order.
        List<String> dispatched = new ArrayList<>();
        new OutboxPublisher(outbox, recordingTo(dispatched), 100, 60_000).tick();

        // Should have dispatched task.dispatch events (from unblocking) + saga.compensate events.
        // The saga.compensate payloads should appear in reverse step_order: b before a.
        List<String> compPayloads = dispatched.stream()
                .filter(e -> e.startsWith("saga.compensate|"))
                .toList();
        assertThat(compPayloads).hasSize(2);
        // Higher step_order (b=1) compensated before lower (a=0)
        assertThat(compPayloads.get(0)).contains("undo-b");
        assertThat(compPayloads.get(1)).contains("undo-a");

        // Steps are now in COMPENSATING state.
        List<SagaStep> steps = sagaRepo.findAll(wf);
        assertThat(steps.stream().filter(s -> "COMPENSATING".equals(s.status())).count())
                .isGreaterThanOrEqualTo(2);
    }

    // -------------------------------------------------------------------------
    // Test 2: PENDING/BLOCKED steps are never compensated
    // -------------------------------------------------------------------------

    @Test
    void skips_unstarted_steps() {
        UUID wf = workflows.create("saga-skip",
                List.of(new TaskSpec("a","echo",null,1),
                        new TaskSpec("b","echo",null,1)),
                List.of(new Edge("a","b")));

        UUID aId = jobId(wf, "a");
        UUID bId = jobId(wf, "b");

        register(wf, aId, 0, "undo-a");
        register(wf, bId, 1, "undo-b"); // b never ran — stays PENDING in saga_steps

        // Only mark a COMPLETED; b stays PENDING.
        tx.executeWithoutResult(s -> sagaRepo.markCompleted(aId));

        orchestrator.compensate(wf);

        List<String> dispatched = new ArrayList<>();
        new OutboxPublisher(outbox, recordingTo(dispatched), 100, 60_000).tick();

        List<String> compEvents = dispatched.stream()
                .filter(e -> e.startsWith("saga.compensate|"))
                .toList();

        // Only a should be compensated; b (PENDING) is excluded.
        assertThat(compEvents).hasSize(1);
        assertThat(compEvents.get(0)).contains("undo-a");
    }

    // -------------------------------------------------------------------------
    // Test 3: a failed compensation rolls the step back to COMPLETED for retry
    // -------------------------------------------------------------------------

    @Test
    void failed_compensation_rolls_back_to_completed_for_retry() {
        UUID wf = workflows.create("saga-retry",
                List.of(new TaskSpec("a","echo",null,1)), List.of());
        UUID aId = jobId(wf, "a");
        register(wf, aId, 0, "undo-a");
        tx.executeWithoutResult(s -> sagaRepo.markCompleted(aId));

        // Find the step.
        SagaStep step = sagaRepo.findAll(wf).get(0);

        // Simulate one failed compensation attempt.
        sagaRepo.beginCompensation(step.id());
        sagaRepo.markCompFailed(step.id(), "network timeout");

        // Step should be back to COMPLETED with 1 attempt logged.
        SagaStep after = sagaRepo.findAll(wf).get(0);
        assertThat(after.status()).isEqualTo("COMPLETED");
        assertThat(after.attempts()).isEqualTo(1);
        assertThat(after.lastError()).isEqualTo("network timeout");
    }

    // -------------------------------------------------------------------------
    // Test 4: exhausted compensation attempts → COMP_FAILED, no more retries
    // -------------------------------------------------------------------------

    @Test
    void exhausted_compensation_becomes_comp_failed() {
        UUID wf = workflows.create("saga-exhaust",
                List.of(new TaskSpec("a","echo",null,1)), List.of());
        UUID aId = jobId(wf, "a");
        register(wf, aId, 0, "undo-a");
        tx.executeWithoutResult(s -> sagaRepo.markCompleted(aId));

        SagaStep step = sagaRepo.findAll(wf).get(0);
        // maxCompAttempts = 3; exhaust all attempts.
        for (int i = 0; i < 3; i++) {
            sagaRepo.beginCompensation(step.id());
            sagaRepo.markCompFailed(step.id(), "boom " + i);
        }

        SagaStep after = sagaRepo.findAll(wf).get(0);
        assertThat(after.status()).isEqualTo("COMP_FAILED");
        assertThat(after.attempts()).isEqualTo(3);
    }

    // -------------------------------------------------------------------------
    // Test 5: markCompensated is idempotent (second call is a no-op)
    // -------------------------------------------------------------------------

    @Test
    void mark_compensated_is_idempotent() {
        UUID wf = workflows.create("saga-idem",
                List.of(new TaskSpec("a","echo",null,1)), List.of());
        UUID aId = jobId(wf, "a");
        register(wf, aId, 0, "undo-a");
        tx.executeWithoutResult(s -> sagaRepo.markCompleted(aId));

        SagaStep step = sagaRepo.findAll(wf).get(0);
        sagaRepo.beginCompensation(step.id());
        sagaRepo.markCompensated(step.id());

        // Second call — no exception, no state change.
        sagaRepo.markCompensated(step.id());

        SagaStep after = sagaRepo.findAll(wf).get(0);
        assertThat(after.status()).isEqualTo("COMPENSATED");
    }

    // -------------------------------------------------------------------------
    // Test 6: 3-step workflow fails halfway, completed steps are compensated
    // -------------------------------------------------------------------------

    @Test
    void workflow_fails_halfway_triggers_saga_on_completed_steps() {
        // a → b → c; a completes, b fails (maxAttempts=1 → DEAD)
        UUID wf = workflows.create("saga-halfway",
                List.of(new TaskSpec("a","echo",null,5),
                        new TaskSpec("b","echo",null,1),  // dies on first failure
                        new TaskSpec("c","echo",null,5)),
                List.of(new Edge("a","b"), new Edge("b","c")));

        UUID aId = jobId(wf, "a");
        register(wf, aId, 0, "undo-a");

        // Complete a (also registers it in saga_steps as COMPLETED).
        markRunning(aId);
        repo.complete(aId, "w1", 1);
        // (Already wired via setSagaRepo in JobRepository.)

        // Fail b — goes DEAD because maxAttempts=1.
        UUID bId = jobId(wf, "b");
        register(wf, bId, 1, "undo-b");
        markRunning(bId);
        repo.fail(bId, "w1", 1, "simulated failure", 0);
        // This call triggers orchestrator.compensate(wf) automatically via WorkflowLifecycle.settle().

        // Drain outbox.
        List<String> dispatched = new ArrayList<>();
        new OutboxPublisher(outbox, recordingTo(dispatched), 100, 60_000).tick();

        // Compensation for a should be dispatched (b never completed so not in compensatable set).
        boolean hasCompA = dispatched.stream()
                .anyMatch(e -> e.startsWith("saga.compensate|") && e.contains("undo-a"));
        assertThat(hasCompA).isTrue();

        // c must be SKIPPED.
        String cStatus = repo.findById(jobId(wf,"c")).orElseThrow().status();
        assertThat(cStatus).isEqualTo("SKIPPED");

        // Workflow must be FAILED.
        String wfStatus = jdbc.queryForObject(
                "SELECT status FROM workflows WHERE id=?", String.class, wf);
        assertThat(wfStatus).isEqualTo("FAILED");
    }

    // -------------------------------------------------------------------------
    // Test 7: crashed worker task buried as DEAD by reaper triggers saga rollback
    // -------------------------------------------------------------------------

    @Test
    void crashed_worker_buried_by_reaper_triggers_saga_compensation() {
        UUID wf = workflows.create("saga-reaper",
                List.of(new TaskSpec("a","echo",null,5),
                        new TaskSpec("b","echo",null,1)), // max_attempts=1
                List.of(new Edge("a","b")));

        UUID aId = jobId(wf, "a");
        register(wf, aId, 0, "undo-a");
        markRunning(aId);
        repo.complete(aId, "w1", 1);

        UUID bId = jobId(wf, "b");
        register(wf, bId, 1, "undo-b");
        markRunning(bId);

        // Worker crashes with expired lease; attempts was already 1 which matches max_attempts (1)
        jdbc.update("UPDATE jobs SET lease_expires_at = now() - interval '10s' WHERE id = ?", bId);

        // Reaper discovers expired lease and buries b as DEAD
        int reaped = repo.reapExpired(10);
        assertThat(reaped).isEqualTo(1);

        // Reaper settlement must have triggered saga compensation for a
        List<String> dispatched = new ArrayList<>();
        new OutboxPublisher(outbox, recordingTo(dispatched), 100, 60_000).tick();

        boolean hasCompA = dispatched.stream()
                .anyMatch(e -> e.startsWith("saga.compensate|") && e.contains("undo-a"));
        assertThat(hasCompA).as("Saga compensation for 'a' must be dispatched when 'b' is buried by reaper").isTrue();
    }

    // -------------------------------------------------------------------------
    // Test 8: scheduled retry sweeper re-dispatches failed compensations up to max_comp_attempts
    // -------------------------------------------------------------------------

    @Test
    void retry_sweep_redispatches_failed_compensation_up_to_max_attempts() {
        UUID wf = workflows.create("saga-sweeper",
                List.of(new TaskSpec("a", "echo", null, 1)), List.of());
        UUID aId = jobId(wf, "a");
        register(wf, aId, 0, "undo-a");

        // Fail job 'a' -> workflow becomes FAILED (nothing to compensate yet because 'a' never completed),
        // or complete 'a' and fail 'b'. Let's use a 2-step workflow so settlement fails naturally.
        UUID wf2 = workflows.create("saga-sweeper-2",
                List.of(new TaskSpec("a", "echo", null, 1),
                        new TaskSpec("b", "echo", null, 1)),
                List.of(new Edge("a", "b")));
        UUID a2 = jobId(wf2, "a");
        UUID b2 = jobId(wf2, "b");
        register(wf2, a2, 0, "undo-a");
        register(wf2, b2, 1, "undo-b");

        markRunning(a2);
        repo.complete(a2, "w1", 1);
        markRunning(b2);
        repo.fail(b2, "w1", 1, "boom", 0);

        // Drain initial attempt=1 compensation
        List<String> dispatched = new ArrayList<>();
        OutboxPublisher pub = new OutboxPublisher(outbox, recordingTo(dispatched), 100, 60_000);
        pub.tick();
        assertThat(dispatched.stream().filter(e -> e.startsWith("saga.compensate|"))).hasSize(1);

        SagaStep step = sagaRepo.findAll(wf2).stream()
                .filter(s -> "undo-a".equals(s.compensationType()))
                .findFirst().orElseThrow();
        assertThat(step.attempts()).isEqualTo(1);

        SagaRetrySweeper sweeper = new SagaRetrySweeper(orchestrator, 5000);

        // Fail attempt 1 -> sweeper re-dispatches attempt 2
        sagaRepo.markCompFailed(step.id(), "transient error 1");
        dispatched.clear();
        sweeper.tick();
        pub.tick();
        List<String> attempt2 = dispatched.stream().filter(e -> e.startsWith("saga.compensate|")).toList();
        assertThat(attempt2).hasSize(1);
        assertThat(attempt2.get(0)).containsPattern("\"attempt\":\\s*2");

        // Fail attempt 2 -> sweeper re-dispatches attempt 3
        sagaRepo.markCompFailed(step.id(), "transient error 2");
        dispatched.clear();
        sweeper.tick();
        pub.tick();
        List<String> attempt3 = dispatched.stream().filter(e -> e.startsWith("saga.compensate|")).toList();
        assertThat(attempt3).hasSize(1);
        assertThat(attempt3.get(0)).containsPattern("\"attempt\":\\s*3");

        // Fail attempt 3 -> max_comp_attempts=3 exhausted -> COMP_FAILED, sweeper stops retrying
        sagaRepo.markCompFailed(step.id(), "permanent error");
        SagaStep exhausted = sagaRepo.findAll(wf2).stream()
                .filter(s -> s.id().equals(step.id())).findFirst().orElseThrow();
        assertThat(exhausted.status()).isEqualTo("COMP_FAILED");

        dispatched.clear();
        sweeper.tick();
        pub.tick();
        assertThat(dispatched.stream().filter(e -> e.startsWith("saga.compensate|"))).isEmpty();
    }

    // -------------------------------------------------------------------------
    // Test 9: parallel branches — failure on one branch waits for running sibling
    //         before settling and compensating all completed steps
    // -------------------------------------------------------------------------

    @Test
    void parallel_branches_compensate_only_after_all_branches_settle() {
        // Branch 1: a1 -> b1 (b1 fails); Branch 2: a2 (still RUNNING when b1 dies)
        UUID wf = workflows.create("saga-parallel",
                List.of(new TaskSpec("a1", "echo", null, 1),
                        new TaskSpec("a2", "echo", null, 1),
                        new TaskSpec("b1", "echo", null, 1)),
                List.of(new Edge("a1", "b1")));

        UUID a1 = jobId(wf, "a1");
        UUID a2 = jobId(wf, "a2");
        UUID b1 = jobId(wf, "b1");
        register(wf, a1, 0, "undo-a1");
        register(wf, a2, 1, "undo-a2");
        register(wf, b1, 2, "undo-b1");

        // Start both root tasks; a1 completes, a2 stays RUNNING
        markRunning(a1);
        markRunning(a2);
        repo.complete(a1, "w1", 1);

        // b1 runs and dies while a2 is still RUNNING
        markRunning(b1);
        repo.fail(b1, "w1", 1, "branch 1 failed", 0);

        // Workflow must still be RUNNING and NO compensations dispatched yet
        String wfMidStatus = jdbc.queryForObject("SELECT status FROM workflows WHERE id=?", String.class, wf);
        assertThat(wfMidStatus).isEqualTo("RUNNING");

        List<String> midOutbox = new ArrayList<>();
        OutboxPublisher pub = new OutboxPublisher(outbox, recordingTo(midOutbox), 100, 60_000);
        pub.tick();
        assertThat(midOutbox.stream().filter(e -> e.startsWith("saga.compensate|"))).isEmpty();

        // Now a2 completes -> workflow settles to FAILED and compensates BOTH a2 and a1 in reverse order
        repo.complete(a2, "w1", 1);

        String wfFinalStatus = jdbc.queryForObject("SELECT status FROM workflows WHERE id=?", String.class, wf);
        assertThat(wfFinalStatus).isEqualTo("FAILED");

        List<String> finalOutbox = new ArrayList<>();
        new OutboxPublisher(outbox, recordingTo(finalOutbox), 100, 60_000).tick();
        List<String> compEvents = finalOutbox.stream().filter(e -> e.startsWith("saga.compensate|")).toList();
        assertThat(compEvents).hasSize(2);
        assertThat(compEvents.get(0)).contains("undo-a2");
        assertThat(compEvents.get(1)).contains("undo-a1");
    }

    // -------------------------------------------------------------------------
    // Helper
    // -------------------------------------------------------------------------

    private KafkaSender recordingTo(List<String> target) {
        return (topic, payload) -> target.add(topic + "|" + payload);
    }
}
