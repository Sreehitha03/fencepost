package dev.ksree.scheduler;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Periodically requeues jobs whose lease expired. Safe to run in every worker process. */
public class Reaper {
    private static final Logger log = LoggerFactory.getLogger(Reaper.class);

    private final JobRepository repo;
    private final long intervalMs;
    private ScheduledExecutorService exec;

    public Reaper(JobRepository repo, long intervalMs) {
        this.repo = repo;
        this.intervalMs = intervalMs;
    }

    public void start() {
        exec = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "reaper");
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
            int n = repo.reapExpired(100);
            if (n > 0) log.warn("reaper: requeued or buried {} job(s) with expired leases", n);
        } catch (Exception e) {
            log.warn("reaper tick failed: {}", e.toString()); // never let the schedule die
        }
    }
}
