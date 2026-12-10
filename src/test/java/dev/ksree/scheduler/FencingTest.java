package dev.ksree.scheduler;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/**
 * Fencing Token Validation Tests (Phase 3 Core).
 *
 * Scenario:
 * 1. Worker A claims a job with fencing token 1 (attempts=1, fencing_token=1).
 * 2. Worker A becomes unresponsive / network partition.
 * 3. Lease expires and Reaper reaps the task back to PENDING.
 * 4. Worker B claims the task with fencing token 2 (attempts=2, fencing_token=2).
 * 5. Worker A wakes up and attempts to commit its stale result using old token 1.
 * 6. Database rejects Worker A's stale update (0 rows updated, returns false).
 * 7. Worker B commits its result using token 2 (succeeds).
 * 8. Exactly one successful execution is persisted; stale writes are discarded.
 */
class FencingTest extends PostgresTestBase {

    @Test
    void staleWorkerWriteIsFencedAndRejected() {
        UUID id = repo.submit("default", "echo", null, null, 5);

        // 1. Worker A claims job
        List<Job> claimedA = repo.claim("worker-A", 1, 1);
        assertThat(claimedA).hasSize(1);
        Job jobA = claimedA.get(0);
        assertThat(jobA.id()).isEqualTo(id);
        int tokenA = jobA.attempts();
        assertThat(tokenA).isEqualTo(1);
        assertThat(jobA.fencingToken()).isEqualTo(1L);

        // 2. Simulate Worker A hanging and lease expiring
        jdbc.update("UPDATE jobs SET lease_expires_at = now() - interval '5 seconds' WHERE id = ?", id);

        // 3. Reaper reaps the job back to PENDING
        int reaped = repo.reapExpired(10);
        assertThat(reaped).isEqualTo(1);
        Job afterReap = repo.findById(id).orElseThrow();
        assertThat(afterReap.status()).isEqualTo("PENDING");

        // 4. Worker B claims the job with higher token
        List<Job> claimedB = repo.claim("worker-B", 1, 30);
        assertThat(claimedB).hasSize(1);
        Job jobB = claimedB.get(0);
        assertThat(jobB.id()).isEqualTo(id);
        int tokenB = jobB.attempts();
        assertThat(tokenB).isEqualTo(2);
        assertThat(jobB.fencingToken()).isEqualTo(2L);

        // 5. Worker A wakes up and attempts to complete with stale token 1
        boolean aCommitted = repo.complete(id, "worker-A", tokenA);
        assertThat(aCommitted).as("Worker A stale commit must be rejected").isFalse();

        // Verify status remains RUNNING (held by Worker B)
        Job midState = repo.findById(id).orElseThrow();
        assertThat(midState.status()).isEqualTo("RUNNING");
        assertThat(midState.lockedBy()).isEqualTo("worker-B");

        // 6. Worker B commits its valid result with token 2
        boolean bCommitted = repo.complete(id, "worker-B", tokenB);
        assertThat(bCommitted).as("Worker B valid commit must succeed").isTrue();

        // 7. Verify final state
        Job finalJob = repo.findById(id).orElseThrow();
        assertThat(finalJob.status()).isEqualTo("SUCCEEDED");
        assertThat(finalJob.attempts()).isEqualTo(2);
        assertThat(finalJob.fencingToken()).isEqualTo(2L);
    }

    @Test
    void staleFailureReportIsAlsoFenced() {
        UUID id = repo.submit("default", "echo", null, null, 5);

        // Worker A claims
        List<Job> claimedA = repo.claim("worker-A", 1, 1);
        int tokenA = claimedA.get(0).attempts();

        // Lease expires & reaped
        jdbc.update("UPDATE jobs SET lease_expires_at = now() - interval '5 seconds' WHERE id = ?", id);
        repo.reapExpired(10);

        // Worker B claims
        List<Job> claimedB = repo.claim("worker-B", 1, 30);
        int tokenB = claimedB.get(0).attempts();

        // Worker A tries to report failure with stale token
        boolean aFailed = repo.fail(id, "worker-A", tokenA, "late timeout failure", 5);
        assertThat(aFailed).as("Stale failure from Worker A must be rejected").isFalse();

        // Worker B succeeds
        boolean bCommitted = repo.complete(id, "worker-B", tokenB);
        assertThat(bCommitted).isTrue();

        Job finalJob = repo.findById(id).orElseThrow();
        assertThat(finalJob.status()).isEqualTo("SUCCEEDED");
    }
}
