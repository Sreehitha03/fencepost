package dev.ksree.scheduler.messaging;

import dev.ksree.scheduler.outbox.KafkaSender;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/**
 * Production implementation of KafkaSender backed by Spring KafkaTemplate.
 * Synchronously blocks until broker ACK (acks=all) so OutboxPublisher only
 * marks events published when broker durability is confirmed.
 */
@Component
@ConditionalOnProperty(name = "kafka.enabled", havingValue = "true")
public class KafkaSenderImpl implements KafkaSender {

    private static final Logger log = LoggerFactory.getLogger(KafkaSenderImpl.class);
    private final KafkaTemplate<String, String> kafkaTemplate;

    public KafkaSenderImpl(KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    @Override
    public void send(String topic, String payload) {
        try {
            // Wait up to 5s for broker ACK to ensure at-least-once durability before outbox commit
            kafkaTemplate.send(topic, payload).get(5, TimeUnit.SECONDS);
            log.debug("Sent event to Kafka topic {}: {}", topic, payload);
        } catch (Exception e) {
            log.error("Kafka send failed for topic {}: {}", topic, e.toString());
            throw new RuntimeException("Kafka publish failed: " + e.getMessage(), e);
        }
    }
}
