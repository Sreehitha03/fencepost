package dev.ksree.scheduler.saga;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.UUID;

/**
 * Spring-managed compensation handler for a specific {@link #type()} dispatched on {@code saga.compensate}.
 */
public interface CompensationAction {
    String type();

    void compensate(UUID stepId, UUID workflowId, UUID jobId, JsonNode payload) throws Exception;
}
