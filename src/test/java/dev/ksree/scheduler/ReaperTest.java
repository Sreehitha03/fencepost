package dev.ksree.scheduler;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class ReaperTest extends PostgresTestBase {

    @Test
    void expiredLeaseIsRequeuedAndStaleWorkerIsFenced() throws Exception {
        UUID id = repo.submit(null, "echo", null, null, null);
        repo.claim("w1", 1, 1);

        assertThat(repo.reapExpired(100)).isZero(); // lease still valid
        Thread.sleep(1500);
        assertThat(repo.reapExpired(100)).isEqualTo(1);

        Job j = repo.findById(id).orElseThrow();
        assertThat(j.status()).isEqualTo("PENDING");
        assertThat(j.attempts()).isEqualTo(1);
        assertThat(j.lockedBy()).isNull();
        assertThat(j.lastError()).contains("lease expired").contains("w1");

        repo.claim("w2", 1, 30);
        assertThat(repo.complete(id, "w1", 1)).as("stale worker must be fenced out").isFalse();
        assertThat(repo.complete(id, "w2", 2)).isTrue();
    }

    @Test
    void heartbeatKeepsLeaseAlive() throws Exception {
        UUID id = repo.submit(null, "echo", null, null, null);
        repo.claim("w1", 1, 1);
        assertThat(repo.extendLeases("w1", 30)).containsExactly(id);
        Thread.sleep(1500);
        assertThat(repo.reapExpired(100)).isZero();
        assertThat(repo.findById(id).orElseThrow().status()).isEqualTo("RUNNING");
    }

    @Test
    void extendLeasesOnlyTouchesOwnJobs() {
        repo.submit(null, "echo", null, null, null);
        repo.submit(null, "echo", null, null, null);
        List<Job> a = repo.claim("w1", 1, 30);
        List<Job> b = repo.claim("w2", 1, 30);
        assertThat(repo.extendLeases("w1", 30)).containsExactly(a.get(0).id());
        assertThat(repo.extendLeases("w2", 30)).containsExactly(b.get(0).id());
        assertThat(repo.extendLeases("nobody", 30)).isEmpty();
    }

    @Test
    void jobThatKeepsExpiringEventuallyGoesDead() throws Exception {
        UUID id = repo.submit(null, "echo", null, null, 1);
        repo.claim("w1", 1, 1);
        Thread.sleep(1500);
        assertThat(repo.reapExpired(100)).isEqualTo(1);
        Job j = repo.findById(id).orElseThrow();
        assertThat(j.status()).isEqualTo("DEAD");
        assertThat(j.finishedAt()).isNotNull();
    }

    @Test
    void staleHolderWithSameWorkerIdIsFencedByAttempt() throws Exception {
        UUID id = repo.submit(null, "echo", null, null, null);
        repo.claim("w1", 1, 1);                       // attempt 1, then the lease expires
        Thread.sleep(1500);
        assertThat(repo.reapExpired(100)).isEqualTo(1);
        repo.claim("w1", 1, 30);                      // same worker id reclaims: attempt 2

        assertThat(repo.complete(id, "w1", 1)).as("old attempt must be fenced out").isFalse();
        assertThat(repo.fail(id, "w1", 1, "stale", 0)).as("old attempt must not fail it either").isFalse();
        assertThat(repo.findById(id).orElseThrow().status()).isEqualTo("RUNNING");
        assertThat(repo.complete(id, "w1", 2)).isTrue();
    }
}
