package dev.ksree.scheduler;

import static org.assertj.core.api.Assertions.assertThat;

import dev.ksree.scheduler.outbox.KafkaSender;
import dev.ksree.scheduler.outbox.OutboxPublisher;
import dev.ksree.scheduler.outbox.OutboxRepository;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Integration tests for the transactional outbox.
 *
 * <p>No Kafka broker is needed: tests inject a recording {@link KafkaSender} stub.
 * All tests run against a real Postgres via the shared {@link PostgresTestBase} container.
 */
class OutboxPublisherTest extends PostgresTestBase {

    @Autowired OutboxRepository outbox;
    @Autowired TransactionTemplate tx;
    @Autowired NamedParameterJdbcTemplate namedJdbc;

    @BeforeEach
    void cleanOutbox() {
        jdbc.execute("TRUNCATE outbox_events, processed_events");
    }

    // -------------------------------------------------------------------------
    // Test 1: happy path — event inserted, publisher forwards it, row marked published
    // -------------------------------------------------------------------------

    @Test
    void publishes_pending_events() {
        tx.executeWithoutResult(s -> outbox.insertEvent("task.dispatch", "{\"jobId\":\"abc\"}"));

        List<String> sent = new ArrayList<>();
        publisher((topic, payload) -> sent.add(topic + "|" + payload)).tick();

        assertThat(sent).hasSize(1).first().asString().startsWith("task.dispatch|");

        int pending = countPending();
        assertThat(pending).isZero();
    }

    // -------------------------------------------------------------------------
    // Test 2: two concurrent publishers grab disjoint rows — SKIP LOCKED
    // -------------------------------------------------------------------------

    @Test
    void skip_locked_no_double_publish() throws InterruptedException {
        for (int i = 0; i < 10; i++) {
            int idx = i;
            tx.executeWithoutResult(s -> outbox.insertEvent("task.dispatch", "{\"i\":" + idx + "}"));
        }

        List<String> allReceived = Collections.synchronizedList(new ArrayList<>());
        CountDownLatch start = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(2);

        for (int t = 0; t < 2; t++) {
            final String pubId = "pub-" + t;
            pool.submit(() -> {
                try { start.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
                new OutboxPublisher(pubId, outbox, (topic, payload) -> {
                    try { Thread.sleep(20); } catch (InterruptedException ignored) {}
                    allReceived.add(payload);
                }, 10, 60_000, 30).tick();
            });
        }
        start.countDown();
        pool.shutdown();
        pool.awaitTermination(5, TimeUnit.SECONDS);

        // Every event sent exactly once — lease lock prevents duplicate claims even during network latency!
        assertThat(allReceived).hasSize(10);
        assertThat(allReceived.stream().distinct().count()).isEqualTo(10);
        assertThat(countPending()).isZero();
    }

    // -------------------------------------------------------------------------
    // Test 3: Kafka down — sender throws — row stays unpublished for retry
    // -------------------------------------------------------------------------

    @Test
    void kafka_down_leaves_events_pending() {
        tx.executeWithoutResult(s -> outbox.insertEvent("task.dispatch", "{\"fail\":true}"));

        // Sender always throws — simulates Kafka being unavailable.
        publisher((topic, payload) -> { throw new RuntimeException("Kafka is down"); }).tick();

        // Row must still be pending — tick() must NOT propagate the exception.
        assertThat(countPending()).isEqualTo(1);
    }

    // -------------------------------------------------------------------------
    // Test 4: at-least-once — if published_at was never written (crash simulation),
    //         the next tick re-delivers the event
    // -------------------------------------------------------------------------

    @Test
    void crash_before_mark_retries_on_next_tick() {
        tx.executeWithoutResult(s -> outbox.insertEvent("task.dispatch", "{\"retry\":true}"));

        List<String> received = new ArrayList<>();
        OutboxPublisher p = publisher((topic, payload) -> received.add(payload));

        // First tick: event is sent and marked published.
        p.tick();
        assertThat(received).hasSize(1);

        // Simulate a crash before markPublished committed: reset published_at to NULL.
        jdbc.execute("UPDATE outbox_events SET published_at = NULL");

        // Second tick: re-sends (at-least-once guarantee).
        p.tick();
        assertThat(received).hasSize(2);
    }

    // -------------------------------------------------------------------------
    // Test 5: idempotency — a consumer that sees the same event_id twice skips the second
    // -------------------------------------------------------------------------

    @Test
    void duplicate_event_id_is_idempotent() {
        UUID eventId = UUID.randomUUID();

        // First delivery.
        Boolean firstTime = tx.execute(status -> {
            if (outbox.isAlreadyProcessed(eventId)) return false;
            outbox.markProcessed(eventId);
            return true;
        });
        assertThat(firstTime).isTrue();

        // Second delivery — same event_id.
        Boolean secondTime = tx.execute(status -> {
            if (outbox.isAlreadyProcessed(eventId)) return false;
            outbox.markProcessed(eventId);
            return true;
        });
        assertThat(secondTime).isFalse();

        // Exactly one row in processed_events.
        Integer n = namedJdbc.queryForObject(
                "SELECT count(*) FROM processed_events WHERE event_id = :id",
                new MapSqlParameterSource("id", eventId), Integer.class);
        assertThat(n).isEqualTo(1);
    }

    // -------------------------------------------------------------------------
    // Helper
    // -------------------------------------------------------------------------

    private OutboxPublisher publisher(KafkaSender sender) {
        return new OutboxPublisher(outbox, sender, 100, 60_000);
    }

    private int countPending() {
        Integer n = jdbc.queryForObject(
                "SELECT count(*) FROM outbox_events WHERE published_at IS NULL", Integer.class);
        return n == null ? 0 : n;
    }
}
