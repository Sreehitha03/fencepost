package dev.ksree.scheduler.outbox;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Wires the outbox publisher as a Spring-managed lifecycle bean.
 *
 * <p>When {@code kafka.enabled=true}, {@link dev.ksree.scheduler.messaging.KafkaSenderImpl} is loaded.
 * Otherwise, {@link #fallbackKafkaSender()} is used as an in-memory/stub sender.
 */
@Configuration
public class OutboxConfig {

    private static final Logger log = LoggerFactory.getLogger(OutboxConfig.class);

    @Bean
    @ConditionalOnMissingBean(KafkaSender.class)
    public KafkaSender fallbackKafkaSender() {
        return (topic, payload) -> log.info("[OUTBOX-STUB] topic={} payload={}", topic, payload);
    }

    @Bean(initMethod = "start", destroyMethod = "stop")
    @ConditionalOnProperty(name = "outbox.enabled", havingValue = "true", matchIfMissing = true)
    public OutboxPublisher outboxPublisher(
            OutboxRepository outbox,
            KafkaSender sender,
            @Value("${outbox.batch-size:50}") int batchSize,
            @Value("${outbox.interval-ms:1000}") long intervalMs) {
        return new OutboxPublisher(outbox, sender, batchSize, intervalMs);
    }
}
