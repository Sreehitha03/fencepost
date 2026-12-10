package dev.ksree.scheduler;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
@ConditionalOnProperty(name = "worker.enabled", havingValue = "true")
public class WorkerConfig {

    @Bean(initMethod = "start", destroyMethod = "stop")
    public Worker worker(JobRepository repo,
                         List<JobHandler> handlers,
                         @Value("${worker.concurrency}") int concurrency,
                         @Value("${worker.lease-seconds}") int leaseSeconds,
                         @Value("${worker.retry-delay-seconds}") int retryDelay) {
        Map<String, JobHandler> byType = handlers.stream()
                .collect(Collectors.toMap(JobHandler::type, Function.identity()));
        String id = "worker-" + UUID.randomUUID().toString().substring(0, 8);
        return new Worker(id, repo, byType, concurrency, leaseSeconds, retryDelay);
    }

    /**
     * Max boost defaults to the whole priority range (200): a job can then eventually outrank any newcomer,
     * so nothing waits forever. With a smaller cap, work more than that many levels below a constant stream
     * of higher-priority jobs can still starve.
     */
    @Bean(initMethod = "start", destroyMethod = "stop")
    @ConditionalOnProperty(name = "worker.aging.enabled", havingValue = "true", matchIfMissing = true)
    public Ager ager(JobRepository repo,
                     @Value("${worker.aging.interval-ms:10000}") long intervalMs,
                     @Value("${worker.aging.step-seconds:30}") int stepSeconds,
                     @Value("${worker.aging.max-boost:200}") int maxBoost) {
        return new Ager(repo, intervalMs, stepSeconds, maxBoost);
    }

    @Bean(initMethod = "start", destroyMethod = "stop")
    public Reaper reaper(JobRepository repo, @Value("${worker.reaper-interval-ms}") long intervalMs) {
        return new Reaper(repo, intervalMs);
    }
}
