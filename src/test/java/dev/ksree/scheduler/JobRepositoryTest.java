package dev.ksree.scheduler;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import org.springframework.dao.DataAccessException;

class JobRepositoryTest extends PostgresTestBase {

    @Test
    void submitThenClaimMovesJobToRunning() {
        UUID id = repo.submit(null, "echo", null, null, null);
        List<Job> claimed = repo.claim("w1", 10, 30);

        assertThat(claimed).hasSize(1);
        Job j = claimed.get(0);
        assertThat(j.id()).isEqualTo(id);
        assertThat(j.status()).isEqualTo("RUNNING");
        assertThat(j.attempts()).isEqualTo(1);
        assertThat(j.lockedBy()).isEqualTo("w1");
        assertThat(j.leaseExpiresAt()).isAfter(Instant.now());
    }

    @Test
    void secondClaimGetsNothingWhileFirstHoldsJob() {
        repo.submit(null, "echo", null, null, null);
        assertThat(repo.claim("w1", 10, 30)).hasSize(1);
        assertThat(repo.claim("w2", 10, 30)).isEmpty();
    }

    @Test
    void delayedJobIsNotClaimedBeforeRunAt() {
        repo.submit(null, "echo", null, Instant.now().plusSeconds(3600), null);
        assertThat(repo.claim("w1", 10, 30)).isEmpty();
    }

    @Test
    void completionFromWorkerWithoutLeaseIsRejected() {
        UUID id = repo.submit(null, "echo", null, null, null);
        repo.claim("w1", 1, 30);

        assertThat(repo.complete(id, "w2", 1)).isFalse();
        assertThat(repo.findById(id).orElseThrow().status()).isEqualTo("RUNNING");

        assertThat(repo.complete(id, "w1", 1)).isTrue();
        assertThat(repo.findById(id).orElseThrow().status()).isEqualTo("SUCCEEDED");
    }

    @Test
    void completingTwiceIsRejectedTheSecondTime() {
        UUID id = repo.submit(null, "echo", null, null, null);
        repo.claim("w1", 1, 30);
        assertThat(repo.complete(id, "w1", 1)).isTrue();
        assertThat(repo.complete(id, "w1", 1)).isFalse();
    }

    @Test
    void failRequeuesUntilAttemptsExhaustedThenDies() {
        UUID id = repo.submit(null, "fail", null, null, 2);

        repo.claim("w1", 1, 30);
        assertThat(repo.fail(id, "w1", 1, "boom", 0)).isTrue();
        Job afterFirst = repo.findById(id).orElseThrow();
        assertThat(afterFirst.status()).isEqualTo("PENDING");
        assertThat(afterFirst.lastError()).isEqualTo("boom");
        assertThat(afterFirst.lockedBy()).isNull();

        repo.claim("w1", 1, 30);
        assertThat(repo.fail(id, "w1", 2, "boom again", 0)).isTrue();
        Job afterSecond = repo.findById(id).orElseThrow();
        assertThat(afterSecond.status()).isEqualTo("DEAD");
        assertThat(afterSecond.attempts()).isEqualTo(2);
        assertThat(repo.claim("w1", 1, 30)).isEmpty();
    }

    // ---------- Step 4: priority and delayed start ----------

    @Test
    void higherPriorityIsClaimedFirstRegardlessOfSubmitOrder() {
        UUID low = repo.submit(null, "echo", null, null, null, 0);
        UUID high = repo.submit(null, "echo", null, null, null, 10);
        UUID mid = repo.submit(null, "echo", null, null, null, 5);

        List<UUID> order = List.of(
                repo.claim("w1", 1, 30).get(0).id(),
                repo.claim("w1", 1, 30).get(0).id(),
                repo.claim("w1", 1, 30).get(0).id());

        assertThat(order).containsExactly(high, mid, low);
    }

    @Test
    void samePriorityIsFifoByRunAt() {
        Instant now = Instant.now();
        UUID oldest = repo.submit(null, "echo", null, now.minusSeconds(30), null, 0);
        UUID newest = repo.submit(null, "echo", null, now.minusSeconds(10), null, 0);
        UUID middle = repo.submit(null, "echo", null, now.minusSeconds(20), null, 0);

        List<Job> claimed = repo.claim("w1", 3, 30);

        assertThat(claimed).extracting(Job::id).containsExactly(oldest, middle, newest);
    }

    @Test
    void delayedHighPriorityJobDoesNotBlockADueLowPriorityJob() {
        repo.submit(null, "echo", null, Instant.now().plusSeconds(3600), null, 100);
        UUID due = repo.submit(null, "echo", null, null, null, 0);

        assertThat(repo.claim("w1", 5, 30)).extracting(Job::id).containsExactly(due);
    }

    @Test
    void priorityDefaultsToZeroAndBaseIsRecorded() {
        Job plain = repo.findById(repo.submit(null, "echo", null, null, null)).orElseThrow();
        Job urgent = repo.findById(repo.submit(null, "echo", null, null, null, 7)).orElseThrow();

        assertThat(plain.priority()).isZero();
        assertThat(urgent.priority()).isEqualTo(7);
        assertThat(urgent.basePriority()).isEqualTo(7);
    }

    @Test
    void databaseRejectsOutOfRangePriority() {
        assertThatThrownBy(() -> repo.submit(null, "echo", null, null, null, 101))
                .isInstanceOf(DataAccessException.class);
    }
}
