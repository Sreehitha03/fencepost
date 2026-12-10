package dev.ksree.scheduler.observability;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.util.concurrent.TimeUnit;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

/**
 * Micrometer metrics exporter for Prometheus & Grafana monitoring.
 */
@Component
public class SchedulerMetrics {

    private final MeterRegistry registry;
    private final Counter tasksDispatched;
    private final Counter taskRetries;
    private final Counter leaseReaped;
    private final Timer taskExecutionTimer;

    public SchedulerMetrics(MeterRegistry registry, JdbcTemplate jdbc) {
        this.registry = registry;

        this.tasksDispatched = Counter.builder("scheduler.tasks.dispatched")
                .description("Total number of tasks dispatched")
                .register(registry);

        this.taskRetries = Counter.builder("scheduler.tasks.retried")
                .description("Total number of task retry events")
                .register(registry);

        this.leaseReaped = Counter.builder("scheduler.leases.reaped")
                .description("Total number of expired leases reclaimed by reaper")
                .register(registry);

        this.taskExecutionTimer = Timer.builder("scheduler.task.duration")
                .description("Task execution duration")
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(registry);

        // Gauges reading directly from Postgres
        Gauge.builder("scheduler.queue.depth", () -> count(jdbc, "SELECT count(*) FROM jobs WHERE status = 'PENDING'"))
                .description("Current number of pending tasks")
                .register(registry);

        Gauge.builder("scheduler.running.tasks", () -> count(jdbc, "SELECT count(*) FROM jobs WHERE status = 'RUNNING'"))
                .description("Current number of running tasks")
                .register(registry);

        Gauge.builder("scheduler.active.workers", () -> count(jdbc, "SELECT count(*) FROM workers WHERE status = 'ACTIVE'"))
                .description("Current number of healthy registered workers")
                .register(registry);
    }

    public void incrementDispatched() {
        tasksDispatched.increment();
    }

    public void incrementRetry() {
        taskRetries.increment();
    }

    public void incrementReaped(int count) {
        leaseReaped.increment(count);
    }

    public void recordDuration(long durationMs) {
        taskExecutionTimer.record(durationMs, TimeUnit.MILLISECONDS);
    }

    private static double count(JdbcTemplate jdbc, String sql) {
        try {
            Integer n = jdbc.queryForObject(sql, Integer.class);
            return n == null ? 0.0 : n.doubleValue();
        } catch (Exception e) {
            return 0.0;
        }
    }
}
