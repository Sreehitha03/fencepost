package dev.ksree.scheduler.outbox;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Background publisher that drains the outbox table into Kafka.
 *
 * <h3>Delivery guarantee</h3>
 * <ol>
 *   <li>Claim a batch of unpublished rows (each row is locked with {@code FOR UPDATE SKIP LOCKED}).
 *   <li>Forward each one to Kafka via {@link KafkaSender#send}. If the send fails, the transaction
 *       in the next step won't mark it published, so the row stays pending and will be retried.
 *   <li>Mark only the successfully sent rows as published ({@code published_at = now()}).
 * </ol>
 *
 * <p>This gives <em>at-least-once</em> delivery: if the publisher crashes after Kafka accepts the
 * message but before {@code markPublished} commits, the row is re-sent on restart. Consumers must
 * be idempotent (see {@link OutboxRepository#isAlreadyProcessed}).
 *
 * <h3>Concurrency</h3>
 * Multiple publisher instances can run safely because {@code SKIP LOCKED} guarantees that each one
 * grabs a disjoint slice of rows. No coordination or leader election is needed.
 *
 * <h3>Testability</h3>
 * The publisher is a plain class with an injected {@link KafkaSender}. Tests inject a recording
 * stub and call {@link #tick()} directly — no scheduler, no Kafka broker required.
 */
public class OutboxPublisher {
    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);

    private final String publisherId;
    private final OutboxRepository outbox;
    private final KafkaSender sender;
    private final int batchSize;
    private final long intervalMs;
    private final int leaseSeconds;

    private ScheduledExecutorService exec;

    public OutboxPublisher(OutboxRepository outbox, KafkaSender sender, int batchSize, long intervalMs) {
        this("pub-" + UUID.randomUUID().toString().substring(0, 8), outbox, sender, batchSize, intervalMs, 30);
    }

    public OutboxPublisher(String publisherId, OutboxRepository outbox, KafkaSender sender, int batchSize, long intervalMs, int leaseSeconds) {
        this.publisherId = publisherId;
        this.outbox = outbox;
        this.sender = sender;
        this.batchSize = batchSize;
        this.intervalMs = intervalMs;
        this.leaseSeconds = leaseSeconds;
    }

    public void start() {
        exec = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "outbox-publisher");
            t.setDaemon(true);
            return t;
        });
        exec.scheduleWithFixedDelay(this::tick, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
        log.info("OutboxPublisher started (batch={}, interval={}ms)", batchSize, intervalMs);
    }

    public void stop() {
        if (exec != null) exec.shutdownNow();
    }

    /**
     * One publisher tick: claim → send → mark published.
     * Exposed package-private so tests can drive it directly.
     */
    public void tick() {
        try {
            List<OutboxEvent> batch = outbox.claimBatch(publisherId, batchSize, leaseSeconds);
            if (batch.isEmpty()) return;

            List<UUID> sent = new ArrayList<>(batch.size());
            for (OutboxEvent event : batch) {
                try {
                    sender.send(event.topic(), event.payload());
                    sent.add(event.id());
                } catch (Exception e) {
                    // Leave this row unpublished; it will be retried next tick.
                    log.warn("outbox: send to topic '{}' failed for event {}: {}", event.topic(), event.id(), e.toString());
                }
            }

            if (!sent.isEmpty()) {
                outbox.markPublished(sent);
                log.debug("outbox: published {} event(s)", sent.size());
            }
        } catch (Exception e) {
            // Never let the schedule die.
            log.warn("outbox tick failed: {}", e.toString());
        }
    }
}
