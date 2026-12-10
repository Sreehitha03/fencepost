package dev.ksree.scheduler;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/**
 * Priority aging, and a side-by-side comparison of FIFO, plain priority and priority with aging.
 * Time is simulated: ageWaitingJobs() takes an "as of" instant and jobs get explicit run_at values in the past,
 * so these tests are instant and deterministic.
 */
class SchedulingTest extends PostgresTestBase {

    private static final int STEP = 60;
    private static final int MAX_BOOST = 200;

    private UUID submit(int priority, Instant runAt) {
        return repo.submit(null, "echo", null, runAt, null, priority);
    }

    private int priorityOf(UUID id) {
        return repo.findById(id).orElseThrow().priority();
    }

    @Test
    void agingRaisesPriorityOneStepAtATime() {
        Instant t0 = Instant.now().minus(Duration.ofDays(1));
        UUID id = submit(3, t0);

        assertThat(repo.ageWaitingJobs(STEP, MAX_BOOST, 1000, t0.plusSeconds(59))).as("not a full step yet").isZero();
        assertThat(priorityOf(id)).isEqualTo(3);

        assertThat(repo.ageWaitingJobs(STEP, MAX_BOOST, 1000, t0.plusSeconds(60))).isEqualTo(1);
        assertThat(priorityOf(id)).isEqualTo(4);

        repo.ageWaitingJobs(STEP, MAX_BOOST, 1000, t0.plusSeconds(600));
        assertThat(priorityOf(id)).as("10 whole steps").isEqualTo(13);
        assertThat(repo.findById(id).orElseThrow().basePriority()).as("the base is never changed").isEqualTo(3);
    }

    @Test
    void agingStopsAtTheMaximumBoost() {
        Instant t0 = Instant.now().minus(Duration.ofDays(1));
        UUID id = submit(3, t0);

        repo.ageWaitingJobs(STEP, 5, 1000, t0.plus(Duration.ofHours(5)));

        assertThat(priorityOf(id)).isEqualTo(8);
    }

    @Test
    void agingIsIdempotent() {
        Instant t0 = Instant.now().minus(Duration.ofDays(1));
        submit(0, t0);

        assertThat(repo.ageWaitingJobs(STEP, MAX_BOOST, 1000, t0.plusSeconds(300))).isEqualTo(1);
        assertThat(repo.ageWaitingJobs(STEP, MAX_BOOST, 1000, t0.plusSeconds(300))).isZero();
    }

    @Test
    void agingLeavesRunningAndFutureJobsAlone() {
        Instant t0 = Instant.now().minus(Duration.ofDays(1));
        UUID running = submit(0, t0);
        repo.claim("w1", 1, 30);
        UUID future = submit(0, Instant.now().plus(Duration.ofHours(2)));

        repo.ageWaitingJobs(STEP, MAX_BOOST, 1000, t0.plus(Duration.ofMinutes(30)));

        assertThat(priorityOf(running)).isZero();
        assertThat(priorityOf(future)).isZero();
    }

    @Test
    void agingWorksThroughTheBacklogInBatches() {
        Instant t0 = Instant.now().minus(Duration.ofDays(1));
        for (int i = 0; i < 5; i++) {
            submit(0, t0);
        }
        Instant later = t0.plus(Duration.ofMinutes(10));

        assertThat(repo.ageWaitingJobs(STEP, MAX_BOOST, 3, later)).isEqualTo(3);
        assertThat(repo.ageWaitingJobs(STEP, MAX_BOOST, 3, later)).isEqualTo(2);
        assertThat(repo.ageWaitingJobs(STEP, MAX_BOOST, 3, later)).isZero();
    }

    @Test
    void anOldLowPriorityJobOvertakesANewHighPriorityJobOnceItHasWaitedLongEnough() {
        Instant t0 = Instant.now().minus(Duration.ofDays(1));
        UUID low = submit(0, t0);
        Instant tenStepsLater = t0.plusSeconds(10L * STEP);
        repo.ageWaitingJobs(STEP, MAX_BOOST, 1000, tenStepsLater);
        submit(10, tenStepsLater); // a fresh priority-10 job: ties with the aged job, and the older one wins the tie

        assertThat(repo.claim("w1", 1, 30).get(0).id()).isEqualTo(low);
    }

    // ---------- policy comparison ----------

    private static final int TICKS = 60;
    private static final int LOW_JOBS = 20;

    private record Result(List<Integer> lowWaits, List<Integer> highWaits, int oldestLowStillWaiting) {
        int max(List<Integer> waits) {
            return waits.isEmpty() ? 0 : Collections.max(waits);
        }

        double avg(List<Integer> waits) {
            return waits.stream().mapToInt(Integer::intValue).average().orElse(0);
        }
    }

    /**
     * One worker serves one job per tick (a tick is one STEP of simulated time).
     * 20 low-priority jobs are queued at t=0 and one high-priority job arrives every tick, so demand exceeds capacity.
     * FIFO: everything has priority 0. PRIORITY: high jobs have priority 10. AGING: priority 10 plus the ager.
     */
    private Result simulate(String policy) {
        jdbc.execute("TRUNCATE workflows, jobs CASCADE");
        Instant t0 = Instant.now().minus(Duration.ofDays(10));
        int highPriority = policy.equals("FIFO") ? 0 : 10;

        Map<UUID, Integer> arrival = new HashMap<>();
        Set<UUID> lows = new HashSet<>();
        for (int i = 0; i < LOW_JOBS; i++) {
            UUID id = submit(0, t0);
            arrival.put(id, 0);
            lows.add(id);
        }

        List<Integer> lowWaits = new ArrayList<>();
        List<Integer> highWaits = new ArrayList<>();
        for (int tick = 1; tick <= TICKS; tick++) {
            Instant now = t0.plusSeconds((long) STEP * tick);
            arrival.put(submit(highPriority, now), tick);
            if (policy.equals("AGING")) {
                repo.ageWaitingJobs(STEP, MAX_BOOST, 1000, now);
            }
            List<Job> claimed = repo.claim("w1", 1, 30);
            if (!claimed.isEmpty()) {
                UUID id = claimed.get(0).id();
                (lows.contains(id) ? lowWaits : highWaits).add(tick - arrival.get(id));
                repo.complete(id, "w1", 1);
            }
        }

        int oldestLow = 0;
        for (UUID id : jdbc.queryForList("SELECT id FROM jobs WHERE status = 'PENDING'", UUID.class)) {
            if (lows.contains(id)) {
                oldestLow = Math.max(oldestLow, TICKS - arrival.get(id));
            }
        }
        return new Result(lowWaits, highWaits, oldestLow);
    }

    @Test
    void comparePolicies() {
        Result fifo = simulate("FIFO");
        Result priority = simulate("PRIORITY");
        Result aging = simulate("AGING");

        System.out.printf("%n%-9s %8s %13s %19s %10s %14s %14s%n", "policy", "low done", "low max wait",
                "low oldest waiting", "high done", "high max wait", "high avg wait");
        for (var e : List.of(Map.entry("FIFO", fifo), Map.entry("PRIORITY", priority), Map.entry("AGING", aging))) {
            Result r = e.getValue();
            System.out.printf("%-9s %8d %13d %19d %10d %14d %14.1f%n", e.getKey(), r.lowWaits().size(),
                    r.max(r.lowWaits()), r.oldestLowStillWaiting(), r.highWaits().size(), r.max(r.highWaits()),
                    r.avg(r.highWaits()));
        }

        // FIFO ignores importance: every high-priority job waits behind the old low-priority backlog.
        assertThat(fifo.lowWaits()).hasSize(LOW_JOBS);
        assertThat(fifo.max(fifo.highWaits())).isGreaterThanOrEqualTo(15);

        // Plain priority is perfect for high-priority jobs and starves the low-priority ones completely.
        assertThat(priority.lowWaits()).isEmpty();
        assertThat(priority.oldestLowStillWaiting()).isEqualTo(TICKS);
        assertThat(priority.max(priority.highWaits())).isZero();

        // Aging serves the low-priority jobs, at a visible cost to high-priority latency.
        assertThat(aging.lowWaits().size()).isGreaterThanOrEqualTo(15);
        assertThat(aging.max(aging.lowWaits())).isLessThan(TICKS);
        assertThat(aging.max(aging.highWaits())).isBetween(1, 25);
    }
}
