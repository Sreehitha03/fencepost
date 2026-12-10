package dev.ksree.scheduler;

import static org.assertj.core.api.Assertions.assertThat;

import dev.ksree.scheduler.observability.MetricsController;
import dev.ksree.scheduler.observability.SchedulerMetrics;
import dev.ksree.scheduler.worker.WorkerRegistry;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

class ObservabilityTest extends PostgresTestBase {

    @Autowired SchedulerMetrics schedulerMetrics;
    @Autowired MeterRegistry meterRegistry;
    @Autowired MetricsController metricsController;
    @Autowired WorkerRegistry workerRegistry;

    @Test
    void metricsControllerReflectsDatabaseState() {
        UUID j1 = repo.submit("default", "echo", null, null, 1);
        UUID j2 = repo.submit("default", "echo", null, null, 1);
        workerRegistry.register("worker-obs", List.of("echo"), 2);

        Map<String, Object> summary = metricsController.summary();
        assertThat(summary.get("queueDepth")).isEqualTo(2);
        assertThat(summary.get("runningJobs")).isEqualTo(0);
        assertThat(summary.get("activeWorkers")).isEqualTo(1);

        // Claim one job
        repo.claim("worker-obs", 1, 30);

        Map<String, Object> afterClaim = metricsController.summary();
        assertThat(afterClaim.get("queueDepth")).isEqualTo(1);
        assertThat(afterClaim.get("runningJobs")).isEqualTo(1);
    }

    @Test
    void micrometerCountersIncrementCorrectly() {
        double beforeDispatched = meterRegistry.get("scheduler.tasks.dispatched").counter().count();
        double beforeRetried = meterRegistry.get("scheduler.tasks.retried").counter().count();

        schedulerMetrics.incrementDispatched();
        schedulerMetrics.incrementRetry();
        schedulerMetrics.incrementReaped(2);

        double afterDispatched = meterRegistry.get("scheduler.tasks.dispatched").counter().count();
        double afterRetried = meterRegistry.get("scheduler.tasks.retried").counter().count();
        double afterReaped = meterRegistry.get("scheduler.leases.reaped").counter().count();

        assertThat(afterDispatched).isEqualTo(beforeDispatched + 1.0);
        assertThat(afterRetried).isEqualTo(beforeRetried + 1.0);
        assertThat(afterReaped).isGreaterThanOrEqualTo(2.0);
    }
}
