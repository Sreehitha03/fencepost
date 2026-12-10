package dev.ksree.scheduler.observability;

import java.util.Map;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/metrics")
public class MetricsController {

    private final JdbcTemplate jdbc;

    public MetricsController(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @GetMapping("/summary")
    public Map<String, Object> summary() {
        int pending = queryCount("SELECT count(*) FROM jobs WHERE status = 'PENDING'");
        int running = queryCount("SELECT count(*) FROM jobs WHERE status = 'RUNNING'");
        int succeeded = queryCount("SELECT count(*) FROM jobs WHERE status = 'SUCCEEDED'");
        int dead = queryCount("SELECT count(*) FROM jobs WHERE status = 'DEAD'");
        int blocked = queryCount("SELECT count(*) FROM jobs WHERE status = 'BLOCKED'");
        int skipped = queryCount("SELECT count(*) FROM jobs WHERE status = 'SKIPPED'");
        int activeWorkers = queryCount("SELECT count(*) FROM workers WHERE status = 'ACTIVE'");
        int totalWorkflows = queryCount("SELECT count(*) FROM workflows");

        return Map.of(
                "queueDepth", pending,
                "runningJobs", running,
                "succeededJobs", succeeded,
                "deadJobs", dead,
                "blockedJobs", blocked,
                "skippedJobs", skipped,
                "activeWorkers", activeWorkers,
                "totalWorkflows", totalWorkflows);
    }

    private int queryCount(String sql) {
        Integer n = jdbc.queryForObject(sql, Integer.class);
        return n == null ? 0 : n;
    }
}
