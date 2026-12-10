package dev.ksree.scheduler;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Poller claims jobs (never more than free capacity) and hands them to a bounded pool.
 * A heartbeat thread keeps leases alive; if it discovers a lease was lost, it interrupts that job.
 * Plain class, not a Spring bean, so tests can run several competing workers in one JVM.
 */
public class Worker {
    private static final Logger log = LoggerFactory.getLogger(Worker.class);

    private final String id;
    private final JobRepository repo;
    private final Map<String, JobHandler> handlers;
    private final int leaseSeconds;
    private final int retryDelaySeconds;

    private final ExecutorService pool;
    private final ScheduledExecutorService heartbeat;
    private final Semaphore permits;
    private final Map<UUID, FutureTask<Void>> inFlight = new ConcurrentHashMap<>();
    private volatile boolean running;
    private volatile boolean crashed; // test hook: behave like kill -9 (no bookkeeping, no heartbeats)
    private Thread poller;

    public Worker(String id, JobRepository repo, Map<String, JobHandler> handlers,
                  int concurrency, int leaseSeconds, int retryDelaySeconds) {
        this.id = id;
        this.repo = repo;
        this.handlers = handlers;
        this.leaseSeconds = leaseSeconds;
        this.retryDelaySeconds = retryDelaySeconds;
        this.pool = Executors.newFixedThreadPool(concurrency);
        this.permits = new Semaphore(concurrency);
        this.heartbeat = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "heartbeat-" + id);
            t.setDaemon(true);
            return t;
        });
    }

    public String id() {
        return id;
    }

    public void start() {
        running = true;
        long hb = Math.max(1, leaseSeconds / 3); // renew well before expiry
        heartbeat.scheduleWithFixedDelay(this::beat, hb, hb, TimeUnit.SECONDS);
        poller = new Thread(this::pollLoop, "poller-" + id);
        poller.setDaemon(true);
        poller.start();
    }

    public void stop() {
        running = false;
        if (poller != null) poller.interrupt();
        heartbeat.shutdownNow();
        pool.shutdown();
        try {
            pool.awaitTermination(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** Test-only: stop heartbeating and abandon in-flight jobs without any DB bookkeeping, like kill -9. */
    void simulateCrash() {
        crashed = true;
        running = false;
        if (poller != null) poller.interrupt();
        heartbeat.shutdownNow();
        pool.shutdownNow();
    }

    private void pollLoop() {
        while (running) {
            try {
                permits.acquire();                       // wait for at least one free slot
                int want = 1 + permits.drainPermits();   // take every other free slot too
                List<Job> claimed = List.of();
                try {
                    List<String> types = (handlers == null || handlers.isEmpty()) ? null : List.copyOf(handlers.keySet());
                    claimed = repo.claim(id, want, leaseSeconds, null, types);
                } finally {
                    permits.release(want - claimed.size()); // give back slots we didn't fill
                }
                if (claimed.isEmpty()) {
                    Thread.sleep(200 + ThreadLocalRandom.current().nextInt(300));
                    continue;
                }
                for (Job job : claimed) {
                    submit(job);
                }
            } catch (InterruptedException e) {
                return;
            } catch (Exception e) {
                log.warn("{}: poll failed: {}", id, e.toString());
                try { Thread.sleep(1000); } catch (InterruptedException ie) { return; }
            }
        }
    }

    private void submit(Job job) {
        // done() fires on normal completion AND on cancel, so the permit and the in-flight entry never leak.
        FutureTask<Void> task = new FutureTask<>(() -> { execute(job); return null; }) {
            @Override
            protected void done() {
                inFlight.remove(job.id());
                permits.release();
            }
        };
        inFlight.put(job.id(), task);
        pool.execute(task);
    }

    private void beat() {
        try {
            Set<UUID> mine = new HashSet<>(inFlight.keySet()); // snapshot BEFORE renewing
            Set<UUID> held = new HashSet<>(repo.extendLeases(id, leaseSeconds));
            for (UUID jobId : mine) {
                if (!held.contains(jobId)) {
                    FutureTask<Void> t = inFlight.get(jobId);
                    if (t != null && t.cancel(true)) {
                        log.warn("{}: lost lease on job {}; interrupted it", id, jobId);
                    }
                }
            }
        } catch (Exception e) {
            // DB blip: do nothing. If it outlasts the lease, the reaper requeues and our writes get fenced.
            log.warn("{}: heartbeat failed: {}", id, e.toString());
        }
    }

    private void execute(Job job) {
        try {
            JobHandler handler = handlers.get(job.type());
            if (handler == null) {
                if (!crashed) fail(job, "no handler for type " + job.type());
                return;
            }
            try {
                handler.handle(job);
            } catch (Exception e) {
                if (!crashed) fail(job, e.toString());
                return;
            }
            if (crashed) return;
            if (!repo.complete(job.id(), id, job.attempts(), job.fencingToken())) {
                log.warn("{}: lost lease on job {}; discarding result", id, job.id());
            }
        } catch (Exception e) {
            log.error("{}: bookkeeping failed for job {}", id, job.id(), e);
        }
    }

    private void fail(Job job, String error) {
        if (!repo.fail(job.id(), id, job.attempts(), job.fencingToken(), error, retryDelaySeconds)) {
            log.warn("{}: lost lease on job {}; discarding failure", id, job.id());
        }
    }
}
