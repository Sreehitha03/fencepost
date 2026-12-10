package dev.ksree.scheduler;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.ksree.scheduler.DagValidator.Edge;
import dev.ksree.scheduler.WorkflowRepository.TaskSpec;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessException;
import org.springframework.beans.factory.annotation.Autowired;
import java.time.Duration;
import java.time.Instant;

class WorkflowTest extends PostgresTestBase {

    @Autowired
    WorkflowRepository workflows;

    private static TaskSpec task(String key) {
        return new TaskSpec(key, "echo", null, null);
    }

    private UUID diamond() {
        return workflows.create("order-processing",
                List.of(task("payment"), task("inventory"), task("notification"), task("shipping")),
                List.of(new Edge("payment", "inventory"), new Edge("payment", "notification"),
                        new Edge("inventory", "shipping"), new Edge("notification", "shipping")));
    }

    private UUID jobId(UUID workflowId, String key) {
        return jdbc.queryForObject("SELECT id FROM jobs WHERE workflow_id = ? AND task_key = ?",
                UUID.class, workflowId, key);
    }

    private String status(UUID workflowId, String key) {
        return repo.findById(jobId(workflowId, key)).orElseThrow().status();
    }

    /** Test shortcut: put the job in the state a worker's claim would leave it in, then finish it the real way. */
    private void runToSuccess(UUID workflowId, String key) {
        UUID id = jobId(workflowId, key);
        jdbc.update("UPDATE jobs SET status = 'RUNNING', locked_by = 'w1', attempts = 1, fencing_token = 1, "
                + "lease_expires_at = now() + interval '30 seconds' WHERE id = ?", id);
        assertThat(repo.complete(id, "w1", 1)).isTrue();
    }

    @Test
    void rootsStartPendingAndTheRestBlocked() {
        UUID wf = diamond();
        assertThat(status(wf, "payment")).isEqualTo("PENDING");
        assertThat(status(wf, "inventory")).isEqualTo("BLOCKED");
        assertThat(status(wf, "notification")).isEqualTo("BLOCKED");
        assertThat(status(wf, "shipping")).isEqualTo("BLOCKED");
        assertThat(jdbc.queryForObject("SELECT count(*) FROM task_dependencies", Integer.class)).isEqualTo(4);
    }

    @Test
    void claimOnlyHandsOutRootsNotBlockedTasks() {
        UUID wf = diamond();
        List<Job> claimed = repo.claim("w1", 10, 30);
        assertThat(claimed).extracting(Job::id).containsExactly(jobId(wf, "payment"));
    }

    @Test
    void invalidGraphIsRejectedAndNothingIsWritten() {
        assertThatThrownBy(() -> workflows.create("bad",
                List.of(task("a"), task("b")),
                List.of(new Edge("a", "b"), new Edge("b", "a"))))
                .isInstanceOf(InvalidDagException.class);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM workflows", Integer.class)).isZero();
        assertThat(jdbc.queryForObject("SELECT count(*) FROM jobs", Integer.class)).isZero();
    }

    @Test
    void childIsUnblockedOnlyAfterAllParentsSucceed() {
        UUID wf = diamond();

        runToSuccess(wf, "payment");
        assertThat(status(wf, "inventory")).isEqualTo("PENDING");
        assertThat(status(wf, "notification")).isEqualTo("PENDING");
        assertThat(status(wf, "shipping")).isEqualTo("BLOCKED");

        runToSuccess(wf, "inventory");
        assertThat(status(wf, "shipping")).as("one parent still running").isEqualTo("BLOCKED");

        runToSuccess(wf, "notification");
        assertThat(status(wf, "shipping")).isEqualTo("PENDING");
    }

    @Test
    void twoParentsFinishingAtTheSameMomentStillUnblockTheChild() throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            for (int i = 0; i < 25; i++) {
                UUID wf = workflows.create("race-" + i,
                        List.of(task("a"), task("b"), task("c")),
                        List.of(new Edge("a", "c"), new Edge("b", "c")));
                for (String key : List.of("a", "b")) {
                    jdbc.update("UPDATE jobs SET status = 'RUNNING', locked_by = 'w1', attempts = 1, fencing_token = 1, "
                            + "lease_expires_at = now() + interval '30 seconds' WHERE id = ?", jobId(wf, key));
                }
                CyclicBarrier start = new CyclicBarrier(2);
                List<Future<Boolean>> results = List.of(
                        pool.submit(() -> { start.await(); return repo.complete(jobId(wf, "a"), "w1", 1); }),
                        pool.submit(() -> { start.await(); return repo.complete(jobId(wf, "b"), "w1", 1); }));
                for (Future<Boolean> f : results) {
                    assertThat(f.get()).isTrue();
                }
                assertThat(status(wf, "c")).as("round %d: child must not stay BLOCKED", i).isEqualTo("PENDING");
            }
        } finally {
            pool.shutdownNow();
        }
    }

    // ---------- Step 3: failure propagation, workflow lifecycle, audit events ----------

    /** A task that dies on its first failure, so one repo.fail() call is enough to make it DEAD. */
    private static TaskSpec oneShot(String key) {
        return new TaskSpec(key, "echo", null, 1);
    }

    private void markRunning(UUID wf, String key) {
        jdbc.update("UPDATE jobs SET status = 'RUNNING', locked_by = 'w1', attempts = 1, fencing_token = 1, "
                + "lease_expires_at = now() + interval '30 seconds' WHERE id = ?", jobId(wf, key));
    }

    private void runToDead(UUID wf, String key) {
        markRunning(wf, key);
        assertThat(repo.fail(jobId(wf, key), "w1", 1, "boom", 0)).isTrue();
    }

    private String workflowStatus(UUID wf) {
        return jdbc.queryForObject("SELECT status FROM workflows WHERE id = ?", String.class, wf);
    }

    private int eventCount(UUID wf, String type) {
        return jdbc.queryForObject("SELECT count(*) FROM job_events WHERE workflow_id = ? AND event_type = ?",
                Integer.class, wf, type);
    }

    @Test
    void failedParentSkipsItsOnlyChildAndFailsTheWorkflow() {
        UUID wf = workflows.create("w", List.of(oneShot("a"), task("b")), List.of(new Edge("a", "b")));

        runToDead(wf, "a");

        assertThat(status(wf, "a")).isEqualTo("DEAD");
        assertThat(status(wf, "b")).isEqualTo("SKIPPED");
        assertThat(workflowStatus(wf)).isEqualTo("FAILED");
        assertThat(eventCount(wf, "WORKFLOW_FAILED")).isEqualTo(1);
    }

    @Test
    void failureSkipsEveryDescendantLevelButNotAnIndependentBranch() {
        // a -> b -> c -> e,  b -> d -> e,  and x is unrelated
        UUID wf = workflows.create("w",
                List.of(oneShot("a"), task("b"), task("c"), task("d"), task("e"), task("x")),
                List.of(new Edge("a", "b"), new Edge("b", "c"), new Edge("b", "d"),
                        new Edge("c", "e"), new Edge("d", "e")));

        runToDead(wf, "a");

        for (String k : List.of("b", "c", "d", "e")) {
            assertThat(status(wf, k)).as(k).isEqualTo("SKIPPED");
        }
        assertThat(status(wf, "x")).isEqualTo("PENDING");
        assertThat(workflowStatus(wf)).as("x can still run, so the workflow is not finished").isEqualTo("RUNNING");

        runToSuccess(wf, "x");
        assertThat(workflowStatus(wf)).isEqualTo("FAILED");
    }

    @Test
    void childWithTwoParentsIsSkippedAsSoonAsOneParentDiesAndStaysSkipped() {
        UUID wf = workflows.create("w", List.of(oneShot("a"), task("b"), task("c")),
                List.of(new Edge("a", "c"), new Edge("b", "c")));
        markRunning(wf, "b");

        runToDead(wf, "a");
        assertThat(status(wf, "c")).as("b is still running, c is already doomed").isEqualTo("SKIPPED");
        assertThat(workflowStatus(wf)).isEqualTo("RUNNING");

        assertThat(repo.complete(jobId(wf, "b"), "w1", 1)).isTrue();
        assertThat(status(wf, "c")).as("b succeeding must not revive c").isEqualTo("SKIPPED");
        assertThat(workflowStatus(wf)).isEqualTo("FAILED");
    }

    @Test
    void parentThatAlreadySucceededIsUntouchedWhenTheOtherParentDies() {
        UUID wf = workflows.create("w", List.of(oneShot("a"), task("b"), task("c")),
                List.of(new Edge("a", "c"), new Edge("b", "c")));

        runToSuccess(wf, "b");
        assertThat(status(wf, "c")).isEqualTo("BLOCKED");

        runToDead(wf, "a");

        assertThat(status(wf, "b")).isEqualTo("SUCCEEDED");
        assertThat(status(wf, "c")).isEqualTo("SKIPPED");
        assertThat(workflowStatus(wf)).isEqualTo("FAILED");
    }

    @Test
    void allTasksSucceedingMakesTheWorkflowSucceed() {
        UUID wf = diamond();
        for (String k : List.of("payment", "inventory", "notification", "shipping")) {
            assertThat(workflowStatus(wf)).isEqualTo("RUNNING");
            runToSuccess(wf, k);
        }
        assertThat(workflowStatus(wf)).isEqualTo("SUCCEEDED");
        assertThat(jdbc.queryForObject("SELECT finished_at IS NOT NULL FROM workflows WHERE id = ?",
                Boolean.class, wf)).isTrue();
        assertThat(eventCount(wf, "WORKFLOW_SUCCEEDED")).isEqualTo(1);
    }

    @Test
    void duplicateFailureReportChangesNothing() {
        UUID wf = workflows.create("w", List.of(oneShot("a"), task("b")), List.of(new Edge("a", "b")));
        markRunning(wf, "a");
        UUID a = jobId(wf, "a");

        assertThat(repo.fail(a, "w1", 1, "boom", 0)).isTrue();
        int eventsAfterFirst = jdbc.queryForObject("SELECT count(*) FROM job_events", Integer.class);

        assertThat(repo.fail(a, "w1", 1, "boom", 0)).as("duplicate report is rejected").isFalse();

        assertThat(jdbc.queryForObject("SELECT count(*) FROM job_events", Integer.class)).isEqualTo(eventsAfterFirst);
        assertThat(eventCount(wf, "DEAD")).isEqualTo(1);
        assertThat(eventCount(wf, "SKIPPED")).isEqualTo(1);
        assertThat(eventCount(wf, "WORKFLOW_FAILED")).isEqualTo(1);
        assertThat(status(wf, "b")).isEqualTo("SKIPPED");
        assertThat(workflowStatus(wf)).isEqualTo("FAILED");
    }

    @Test
    void failureAndSuccessAtTheSameMomentNeverUnblockTheChild() throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            for (int i = 0; i < 25; i++) {
                UUID wf = workflows.create("race-" + i, List.of(oneShot("a"), oneShot("b"), task("c")),
                        List.of(new Edge("a", "c"), new Edge("b", "c")));
                markRunning(wf, "a");
                markRunning(wf, "b");
                CyclicBarrier start = new CyclicBarrier(2);
                Future<Boolean> failA = pool.submit(() -> {
                    start.await();
                    return repo.fail(jobId(wf, "a"), "w1", 1, "boom", 0);
                });
                Future<Boolean> doneB = pool.submit(() -> {
                    start.await();
                    return repo.complete(jobId(wf, "b"), "w1", 1);
                });
                assertThat(failA.get()).isTrue();
                assertThat(doneB.get()).isTrue();

                assertThat(status(wf, "c")).as("round %d", i).isEqualTo("SKIPPED");
                assertThat(workflowStatus(wf)).as("round %d", i).isEqualTo("FAILED");
                assertThat(eventCount(wf, "WORKFLOW_FAILED")).as("round %d", i).isEqualTo(1);
            }
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void twoLastTasksFinishingTogetherSettleTheWorkflowExactlyOnce() throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            for (int i = 0; i < 25; i++) {
                UUID wf = workflows.create("settle-" + i, List.of(task("x"), task("y")), List.of());
                markRunning(wf, "x");
                markRunning(wf, "y");
                CyclicBarrier start = new CyclicBarrier(2);
                List<Future<Boolean>> results = List.of(
                        pool.submit(() -> { start.await(); return repo.complete(jobId(wf, "x"), "w1", 1); }),
                        pool.submit(() -> { start.await(); return repo.complete(jobId(wf, "y"), "w1", 1); }));
                for (Future<Boolean> f : results) {
                    assertThat(f.get()).isTrue();
                }
                assertThat(workflowStatus(wf)).as("round %d", i).isEqualTo("SUCCEEDED");
                assertThat(eventCount(wf, "WORKFLOW_SUCCEEDED")).as("round %d", i).isEqualTo(1);
            }
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void failFastSkipsEverythingNotStartedButLetsRunningTasksFinish() {
        UUID wf = workflows.create("w", "FAIL_FAST",
                List.of(oneShot("a"), task("b"), task("x"), task("y")),
                List.of(new Edge("a", "b")));
        markRunning(wf, "y");

        runToDead(wf, "a");

        assertThat(status(wf, "b")).isEqualTo("SKIPPED");
        assertThat(status(wf, "x")).as("independent but not started").isEqualTo("SKIPPED");
        assertThat(status(wf, "y")).as("already running").isEqualTo("RUNNING");
        assertThat(workflowStatus(wf)).as("y is still executing").isEqualTo("RUNNING");

        assertThat(repo.complete(jobId(wf, "y"), "w1", 1)).isTrue();
        assertThat(workflowStatus(wf)).isEqualTo("FAILED");
    }

    @Test
    void retryBackoffIsReportedAsWaitingNotFailed() {
        UUID wf = workflows.create("w", List.of(task("a")), List.of());
        markRunning(wf, "a");

        assertThat(repo.fail(jobId(wf, "a"), "w1", 1, "flaky", 3600)).isTrue();

        assertThat(status(wf, "a")).isEqualTo("PENDING");
        assertThat(workflowStatus(wf)).isEqualTo("RUNNING");
        assertThat(workflows.find(wf).orElseThrow().status()).isEqualTo("WAITING");
        assertThat(eventCount(wf, "RETRY_SCHEDULED")).isEqualTo(1);
    }

    @Test
    void jobBuriedByTheReaperAlsoSkipsItsChildren() throws Exception {
        UUID wf = workflows.create("w", List.of(oneShot("a"), task("b")), List.of(new Edge("a", "b")));
        markRunning(wf, "a");
        jdbc.update("UPDATE jobs SET lease_expires_at = now() - interval '5 seconds' WHERE id = ?", jobId(wf, "a"));

        assertThat(repo.reapExpired(10)).isEqualTo(1);

        assertThat(status(wf, "a")).isEqualTo("DEAD");
        assertThat(status(wf, "b")).isEqualTo("SKIPPED");
        assertThat(workflowStatus(wf)).isEqualTo("FAILED");
    }

    @Test
    void auditTrailRecordsTheLifecycleInOrder() {
        UUID wf = workflows.create("w", List.of(task("a"), task("b")), List.of(new Edge("a", "b")));
        runToSuccess(wf, "a");
        runToSuccess(wf, "b");

        List<String> types = jdbc.queryForList(
                "SELECT event_type FROM job_events WHERE workflow_id = ? ORDER BY id", String.class, wf);

        assertThat(types).containsExactly("WORKFLOW_CREATED", "CREATED", "CREATED",
                "SUCCEEDED", "UNBLOCKED", "SUCCEEDED", "WORKFLOW_SUCCEEDED");
    }

    @Test
    void eventsCannotBeUpdatedOrDeleted() {
        UUID wf = diamond();
        assertThatThrownBy(() -> jdbc.update("UPDATE job_events SET event_type = 'X' WHERE workflow_id = ?", wf))
                .isInstanceOf(DataAccessException.class).hasMessageContaining("append-only");
        assertThatThrownBy(() -> jdbc.update("DELETE FROM job_events WHERE workflow_id = ?", wf))
                .isInstanceOf(DataAccessException.class).hasMessageContaining("append-only");
    }

    @Test
    void skippedAndSucceededTasksCanNeverBeResurrected() {
        UUID wf = workflows.create("w", List.of(oneShot("a"), task("b"), task("c")),
                List.of(new Edge("a", "b")));
        runToSuccess(wf, "c");
        runToDead(wf, "a");

        assertThatThrownBy(() -> jdbc.update("UPDATE jobs SET status = 'PENDING' WHERE id = ?", jobId(wf, "b")))
                .isInstanceOf(DataAccessException.class).hasMessageContaining("cannot become");
        assertThatThrownBy(() -> jdbc.update("UPDATE jobs SET status = 'PENDING' WHERE id = ?", jobId(wf, "c")))
                .isInstanceOf(DataAccessException.class).hasMessageContaining("cannot become");
    }

    @Test
    void cancelledWorkflowIsNeverOverwrittenBySettling() {
        UUID wf = workflows.create("w", List.of(task("a")), List.of());
        jdbc.update("UPDATE workflows SET status = 'CANCELLED', finished_at = now() WHERE id = ?", wf);

        runToSuccess(wf, "a");

        assertThat(workflowStatus(wf)).isEqualTo("CANCELLED");
        assertThat(eventCount(wf, "WORKFLOW_SUCCEEDED")).isZero();
    }

    // ---------- Step 4: priority and delayed start inside workflows ----------

    @Test
    void taskPriorityDecidesWhichReadyTaskIsClaimedFirst() {
        UUID wf = workflows.create("w", WorkflowRepository.DEFAULT_POLICY,
                List.of(new TaskSpec("low", "echo", null, null, -5, null),
                        new TaskSpec("high", "echo", null, null, 50, null)),
                List.of());

        assertThat(repo.claim("w1", 1, 30)).extracting(Job::id).containsExactly(jobId(wf, "high"));
    }

    @Test
    void delayedRootTaskIsNotClaimedBeforeItsStartTime() {
        UUID wf = workflows.create("w", WorkflowRepository.DEFAULT_POLICY,
                List.of(new TaskSpec("later", "echo", null, null, null, Instant.now().plus(Duration.ofHours(1)))),
                List.of());

        assertThat(status(wf, "later")).isEqualTo("PENDING");
        assertThat(repo.claim("w1", 5, 30)).isEmpty();
    }

    @Test
    void unblockedChildStartsWaitingWhenItBecomesEligibleNotWhenTheWorkflowWasSubmitted() {
        UUID wf = workflows.create("w", List.of(task("a"), task("b")), List.of(new Edge("a", "b")));
        jdbc.update("UPDATE jobs SET run_at = now() - interval '2 days' WHERE id = ?", jobId(wf, "b"));

        runToSuccess(wf, "a");

        assertThat(jdbc.queryForObject("SELECT run_at > now() - interval '1 minute' FROM jobs WHERE id = ?",
                Boolean.class, jobId(wf, "b"))).isTrue();
    }

    @Test
    void delayedChildKeepsItsStartTimeAfterUnblocking() {
        UUID wf = workflows.create("w", WorkflowRepository.DEFAULT_POLICY,
                List.of(task("a"), new TaskSpec("b", "echo", null, null, null, Instant.now().plus(Duration.ofHours(1)))),
                List.of(new Edge("a", "b")));

        runToSuccess(wf, "a");

        assertThat(status(wf, "b")).isEqualTo("PENDING");
        assertThat(repo.claim("w1", 5, 30)).isEmpty();
        assertThat(jdbc.queryForObject("SELECT run_at > now() + interval '30 minutes' FROM jobs WHERE id = ?",
                Boolean.class, jobId(wf, "b"))).isTrue();
    }
}
