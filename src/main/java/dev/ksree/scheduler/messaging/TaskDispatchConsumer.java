package dev.ksree.scheduler.messaging;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.ksree.scheduler.outbox.OutboxRepository;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Kafka consumer for task dispatch events.
 * Idempotently handles task notifications published by OutboxPublisher.
 */
@Component
@ConditionalOnProperty(name = "kafka.enabled", havingValue = "true")
public class TaskDispatchConsumer {

    private static final Logger log = LoggerFactory.getLogger(TaskDispatchConsumer.class);

    private final ObjectMapper mapper;
    private final OutboxRepository outbox;

    public TaskDispatchConsumer(ObjectMapper mapper, OutboxRepository outbox) {
        this.mapper = mapper;
        this.outbox = outbox;
    }

    @KafkaListener(topics = "task.dispatch", groupId = "workflow-dispatch-workers")
    public void onTaskDispatch(String payload) {
        try {
            JsonNode root = mapper.readTree(payload);
            String jobIdStr = root.path("jobId").asText(null);
            if (jobIdStr == null) {
                log.warn("Received malformed task.dispatch event: {}", payload);
                return;
            }
            UUID jobId = UUID.fromString(jobIdStr);
            log.info("Kafka consumer received dispatch event for job {}", jobId);
            // Worker pool claims from database where status is PENDING and run_at <= now()
        } catch (Exception e) {
            log.error("Failed to process task.dispatch payload: {}", payload, e);
        }
    }
}
