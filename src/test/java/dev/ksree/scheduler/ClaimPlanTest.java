package dev.ksree.scheduler;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import org.junit.jupiter.api.Test;

/** Week 1 definition of done: the claim query's plan uses the partial index. Paste the printed plan in your README. */
class ClaimPlanTest extends PostgresTestBase {

    @Test
    void claimQueryUsesPartialIndex() {
        jdbc.update("INSERT INTO jobs (type) SELECT 'echo' FROM generate_series(1, 20000)");
        // Most rows are finished, as in a real system: only a few remain PENDING.
        jdbc.update("UPDATE jobs SET status = 'SUCCEEDED', finished_at = now() WHERE id IN "
                + "(SELECT id FROM jobs LIMIT 19900)");
        jdbc.execute("ANALYZE jobs");

        List<String> plan = jdbc.queryForList(
                "EXPLAIN SELECT id FROM jobs WHERE status = 'PENDING' AND run_at <= now() "
                        + "ORDER BY priority DESC, run_at LIMIT 10 FOR UPDATE SKIP LOCKED",
                String.class);
        plan.forEach(l -> System.out.println("PLAN: " + l));

        assertThat(String.join("\n", plan)).contains("idx_jobs_claim");
    }
}
