package dev.ksree.scheduler.messaging;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.ksree.scheduler.saga.CompensationAction;
import dev.ksree.scheduler.saga.SagaRepository;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Kafka consumer for saga compensation events.
 * Executes the undo action for a failed step and acknowledges completion in the database.
 */
@Component
@ConditionalOnProperty(name = "kafka.enabled", havingValue = "true")
public class SagaCompensationConsumer {

    private static final Logger log = LoggerFactory.getLogger(SagaCompensationConsumer.class);

    @FunctionalInterface
    public interface CompensationHandler {
        void compensate(UUID stepId, UUID workflowId, UUID jobId, String compensationType, JsonNode payload) throws Exception;
    }

    private final ObjectMapper mapper;
    private final SagaRepository sagaRepo;
    private final Map<String, CompensationHandler> customHandlers = new ConcurrentHashMap<>();

    public SagaCompensationConsumer(ObjectMapper mapper, SagaRepository sagaRepo) {
        this(mapper, sagaRepo, List.of());
    }

    @Autowired
    public SagaCompensationConsumer(ObjectMapper mapper, SagaRepository sagaRepo, List<CompensationAction> actions) {
        this.mapper = mapper;
        this.sagaRepo = sagaRepo;
        if (actions != null) {
            for (CompensationAction action : actions) {
                registerHandler(action.type(),
                        (stepId, wfId, jobId, compType, payload) -> action.compensate(stepId, wfId, jobId, payload));
            }
        }
    }

    public void registerHandler(String compensationType, CompensationHandler handler) {
        customHandlers.put(compensationType, handler);
    }

    @KafkaListener(topics = "saga.compensate", groupId = "saga-compensation-workers")
    public void onCompensate(String payload) {
        UUID stepId = null;
        try {
            JsonNode root = mapper.readTree(payload);
            String stepIdStr = root.path("stepId").asText(null);
            String compType = root.path("compensationType").asText(null);
            if (stepIdStr == null) {
                log.warn("Received malformed saga.compensate event: {}", payload);
                return;
            }

            stepId = UUID.fromString(stepIdStr);
            String wfIdStr = root.path("workflowId").asText(null);
            String jobIdStr = root.path("jobId").asText(null);
            UUID workflowId = wfIdStr != null ? UUID.fromString(wfIdStr) : null;
            UUID jobId = jobIdStr != null ? UUID.fromString(jobIdStr) : null;

            log.info("Executing compensation action '{}' for saga step {}", compType, stepId);

            CompensationHandler handler = compType != null ? customHandlers.get(compType) : null;
            if (handler != null) {
                handler.compensate(stepId, workflowId, jobId, compType, root);
            } else {
                throw new IllegalStateException("No compensation handler registered for type: " + compType);
            }

            sagaRepo.markCompensated(stepId);
            log.info("Successfully marked saga step {} as COMPENSATED", stepId);
        } catch (Exception e) {
            log.error("Failed executing saga compensation for payload {}: {}", payload, e.toString());
            if (stepId != null) {
                sagaRepo.markCompFailed(stepId, e.getMessage());
            }
            throw new RuntimeException("Saga compensation failed: " + e.getMessage(), e);
        }
    }
}
