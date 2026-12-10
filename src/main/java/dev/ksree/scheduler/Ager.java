package dev.ksree.scheduler;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Periodically raises the priority of jobs that have been waiting, so low-priority work can't starve. */
public class Ager {
    private static final Logger log = LoggerFactory.getLogger(Ager.class);

    private final JobRepository repo;
    private final long intervalMs;
    private final int stepSeconds;
    private final int maxBoost;
    private ScheduledExecutorService exec;

    public Ager(JobRepository repo, long intervalMs, int stepSeconds, int maxBoost) {
        this.repo = repo;
        this.intervalMs = intervalMs;
        this.stepSeconds = stepSeconds;
        this.maxBoost = maxBoost;
    }

    public void start() {
        exec = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "ager");
            t.setDaemon(true);
            return t;
        });
        exec.scheduleWithFixedDelay(this::tick, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
    }

    public void stop() {
        if (exec != null) exec.shutdownNow();
    }

    void tick() {
        try {
            int n = repo.ageWaitingJobs(stepSeconds, maxBoost, 1000);
            if (n > 0) log.debug("ager: boosted {} waiting job(s)", n);
        } catch (Exception e) {
            log.warn("ager tick failed: {}", e.toString()); // never let the schedule die
        }
    }
}
