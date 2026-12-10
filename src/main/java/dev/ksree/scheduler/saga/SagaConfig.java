package dev.ksree.scheduler.saga;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Wires background saga retry sweeping for failed compensation attempts.
 */
@Configuration
public class SagaConfig {

    @Bean(initMethod = "start", destroyMethod = "stop")
    @ConditionalOnProperty(name = "saga.retry.enabled", havingValue = "true", matchIfMissing = true)
    public SagaRetrySweeper sagaRetrySweeper(
            SagaOrchestrator orchestrator,
            @Value("${saga.retry.interval-ms:5000}") long intervalMs) {
        return new SagaRetrySweeper(orchestrator, intervalMs);
    }
}
