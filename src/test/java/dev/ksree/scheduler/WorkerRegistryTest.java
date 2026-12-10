package dev.ksree.scheduler;

import static org.assertj.core.api.Assertions.assertThat;

import dev.ksree.scheduler.worker.WorkerRegistry;
import dev.ksree.scheduler.worker.WorkerRegistry.WorkerInfo;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

class WorkerRegistryTest extends PostgresTestBase {

    @Autowired
    WorkerRegistry registry;

    @BeforeEach
    void cleanWorkers() {
        jdbc.execute("TRUNCATE workers CASCADE");
    }

    @Test
    void registerAndHeartbeatUpdatesWorkerState() {
        registry.register("worker-1", List.of("echo", "payment"), 4);

        Optional<WorkerInfo> info = registry.find("worker-1");
        assertThat(info).isPresent();
        assertThat(info.get().id()).isEqualTo("worker-1");
        assertThat(info.get().taskTypes()).containsExactly("echo", "payment");
        assertThat(info.get().capacity()).isEqualTo(4);
        assertThat(info.get().status()).isEqualTo("ACTIVE");

        // Send heartbeat
        boolean hb = registry.heartbeat("worker-1");
        assertThat(hb).isTrue();

        List<WorkerInfo> active = registry.listActive();
        assertThat(active).hasSize(1);
        assertThat(active.get(0).id()).isEqualTo("worker-1");
    }

    @Test
    void deadWorkerIsReapedWhenHeartbeatExpires() {
        registry.register("worker-slow", List.of("echo"), 2);

        // Simulate heartbeat from 2 minutes ago
        jdbc.update("UPDATE workers SET last_heartbeat = now() - interval '2 minutes' WHERE id = 'worker-slow'");

        int reaped = registry.reapDeadWorkers(60); // 60s timeout
        assertThat(reaped).isEqualTo(1);

        Optional<WorkerInfo> info = registry.find("worker-slow");
        assertThat(info).isPresent();
        assertThat(info.get().status()).isEqualTo("DEAD");

        List<WorkerInfo> active = registry.listActive();
        assertThat(active).isEmpty();
    }
}
