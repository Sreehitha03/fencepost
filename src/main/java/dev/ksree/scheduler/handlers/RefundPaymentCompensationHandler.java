package dev.ksree.scheduler.handlers;

import com.fasterxml.jackson.databind.JsonNode;
import dev.ksree.scheduler.saga.CompensationAction;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
public class RefundPaymentCompensationHandler implements CompensationAction {

    private static final Logger log = LoggerFactory.getLogger(RefundPaymentCompensationHandler.class);

    @Override
    public String type() {
        return "refund_payment";
    }

    @Override
    public void compensate(UUID stepId, UUID workflowId, UUID jobId, JsonNode payload) {
        log.info("Executing built-in refund_payment compensation for workflow={} job={} step={}",
                workflowId, jobId, stepId);
    }
}
