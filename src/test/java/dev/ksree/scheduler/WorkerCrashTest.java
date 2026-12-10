package dev.ksree.scheduler;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/** In-JVM versions of the week 2 failure tests. The real kill -9 version is scripts/chaos-kill9.sh. */
class WorkerCrashTest extends PostgresTestBase {

    @Test
    void jobSurvivesWorkerCrash() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        CountDownLatch started = new CountDownLatch(1);
        JobHandler hangOnce = new JobHandler() {
            public String type() { return "hang-once"; }
            public void handle(Job job) throws Exception {
                if (calls.incrementAndGet() == 1) {
                    started.countDown();
                    Thread.sleep(60_000); // the "crashed" worker never gets past here
                }
            }
        };
        UUID id = repo.submit(null, "hang-once", null, null, null);

        Worker a = new Worker("A", repo, Map.of("hang-once", hangOnce), 1, 2, 1);
        a.start();
        assertThat(started.await(10, TimeUnit.SECONDS)).isTrue();
        a.simulateCrash();

        Reaper reaper = new Reaper(repo, 300);
        reaper.start();
        Worker b = new Worker("B", repo, Map.of("hang-once", hangOnce), 1, 30, 1);
        b.start();
        try {
            awaitStatus(id, "SUCCEEDED", Duration.ofSeconds(20));
        } finally {
            b.stop();
            reaper.stop();
        }

        Job j = repo.findById(id).orElseThrow();
        assertThat(j.status()).isEqualTo("SUCCEEDED");
        assertThat(j.attempts()).isEqualTo(2);       // at-least-once: it ran twice
        assertThat(j.lockedBy()).isEqualTo("B");
        assertThat(calls.get()).isEqualTo(2);
    }

    @Test
    void heartbeatKeepsLongJobFromBeingReaped() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        JobHandler slow = new JobHandler() {
            public String type() { return "slow"; }
            public void handle(Job job) throws Exception {
                calls.incrementAndGet();
                Thread.sleep(6_000); // 3x the 2s lease: survives only if heartbeats work
            }
        };
        UUID id = repo.submit(null, "slow", null, null, null);

        Reaper reaper = new Reaper(repo, 300);
        reaper.start();
        Worker w = new Worker("W", repo, Map.of("slow", slow), 1, 2, 1);
        w.start();
        try {
            awaitStatus(id, "SUCCEEDED", Duration.ofSeconds(30));
        } finally {
            w.stop();
            reaper.stop();
        }

        assertThat(repo.findById(id).orElseThrow().attempts()).isEqualTo(1);
        assertThat(calls.get()).isEqualTo(1);
    }

    private void awaitStatus(UUID id, String status, Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            if (status.equals(repo.findById(id).orElseThrow().status())) return;
            Thread.sleep(100);
        }
    }
}
