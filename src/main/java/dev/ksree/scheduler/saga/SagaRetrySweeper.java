package dev.ksree.scheduler.saga;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Periodically re-dispatches compensation for FAILED workflows whose steps rolled back to
 * {@code COMPLETED} after a transient compensation failure and still have remaining attempts.
 */
public class SagaRetrySweeper {

    private static final Logger log = LoggerFactory.getLogger(SagaRetrySweeper.class);

    private final SagaOrchestrator orchestrator;
    private final long intervalMs;
    private ScheduledExecutorService exec;

    public SagaRetrySweeper(SagaOrchestrator orchestrator, long intervalMs) {
        this.orchestrator = orchestrator;
        this.intervalMs = intervalMs;
    }

    public void start() {
        exec = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "saga-retry-sweeper");
            t.setDaemon(true);
            return t;
        });
        exec.scheduleWithFixedDelay(this::tick, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
        log.info("SagaRetrySweeper started (interval={}ms)", intervalMs);
    }

    public void stop() {
        if (exec != null) exec.shutdownNow();
    }

    public void tick() {
        try {
            int retried = orchestrator.retryPendingCompensations();
            if (retried > 0) {
                log.info("saga-retry: re-dispatched compensations for {} workflow(s)", retried);
            }
        } catch (Exception e) {
            log.warn("saga-retry tick failed: {}", e.toString());
        }
    }
}
