package dev.ksree.scheduler;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/** Week 1 definition of done: competing workers, 10k jobs, zero double claims. */
class RaceTest extends PostgresTestBase {

    static final int JOBS = 10_000;
    static final int WORKERS = 4;

    @Test
    void tenThousandJobsFourWorkersEveryJobRunsExactlyOnce() throws Exception {
        jdbc.update("INSERT INTO jobs (type) SELECT 'count' FROM generate_series(1, ?)", JOBS);

        Map<UUID, AtomicInteger> runs = new ConcurrentHashMap<>();
        JobHandler counting = new JobHandler() {
            public String type() { return "count"; }
            public void handle(Job job) {
                runs.computeIfAbsent(job.id(), k -> new AtomicInteger()).incrementAndGet();
            }
        };

        List<Worker> workers = new ArrayList<>();
        for (int i = 0; i < WORKERS; i++) {
            workers.add(new Worker("race-" + i, repo, Map.of("count", counting), 4, 30, 1));
        }
        long start = System.nanoTime();
        workers.forEach(Worker::start);

        try {
            long deadline = System.nanoTime() + Duration.ofSeconds(120).toNanos();
            while (System.nanoTime() < deadline) {
                Integer done = jdbc.queryForObject(
                        "SELECT count(*) FROM jobs WHERE status = 'SUCCEEDED'", Integer.class);
                if (done != null && done == JOBS) break;
                Thread.sleep(200);
            }
        } finally {
            workers.forEach(Worker::stop);
        }
        double secs = (System.nanoTime() - start) / 1e9;
        System.out.printf("RACE: %d jobs, %d workers, %.1fs (%.0f jobs/s)%n", JOBS, WORKERS, secs, JOBS / secs);

        assertThat(jdbc.queryForObject("SELECT count(*) FROM jobs WHERE status = 'SUCCEEDED'", Integer.class))
                .isEqualTo(JOBS);
        assertThat(runs).hasSize(JOBS);
        assertThat(runs.values()).allMatch(c -> c.get() == 1);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM jobs WHERE attempts <> 1", Integer.class)).isZero();
    }
}
