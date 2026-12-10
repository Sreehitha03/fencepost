package dev.ksree.scheduler.outbox;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * Data-access layer for the transactional outbox.
 *
 * <p><b>Write path</b> ({@link #insertEvent}): must be called inside the caller's transaction
 * (Propagation.MANDATORY). The event and the business state change commit together — or not at all.
 *
 * <p><b>Read path</b> ({@link #claimBatch} / {@link #markPublished}): used only by
 * {@link OutboxPublisher}, outside any application transaction (Propagation.REQUIRES_NEW so each
 * publisher tick is its own short transaction and rows are released quickly).
 *
 * <p><b>Idempotency</b> ({@link #isAlreadyProcessed} / {@link #markProcessed}): consumers call
 * these inside their own transaction to prevent duplicate side effects.
 */
@Repository
public class OutboxRepository {

    private final NamedParameterJdbcTemplate jdbc;

    public OutboxRepository(NamedParameterJdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    // -------------------------------------------------------------------------
    // Write path: called inside the business transaction
    // -------------------------------------------------------------------------

    /**
     * Insert one outbox event in the caller's current transaction.
     * Propagation.MANDATORY enforces that the caller already has a transaction open;
     * this method must never start its own, or the atomicity guarantee is lost.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public UUID insertEvent(String topic, String payloadJson) {
        return jdbc.queryForObject(
                "INSERT INTO outbox_events (topic, payload) VALUES (:topic, CAST(:payload AS jsonb)) RETURNING id",
                new MapSqlParameterSource()
                        .addValue("topic", topic)
                        .addValue("payload", payloadJson),
                UUID.class);
    }

    // -------------------------------------------------------------------------
    // Publisher read path: each call is its own short transaction
    // -------------------------------------------------------------------------

    /**
     * Atomically claim up to {@code batch} unpublished events using a lease lock.
     * {@code FOR UPDATE SKIP LOCKED} guarantees that concurrent publisher instances
     * claim disjoint subsets of events without deadlocking.
     * Even after this transaction commits, {@code locked_until} prevents other publisher
     * threads from claiming these same events while {@code sender.send()} is executing.
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public List<OutboxEvent> claimBatch(String publisherId, int batch, int leaseSeconds) {
        String sql = """
                WITH next AS (
                  SELECT id FROM outbox_events
                  WHERE published_at IS NULL
                    AND (locked_until IS NULL OR locked_until < now())
                  ORDER BY created_at
                  LIMIT :batch
                  FOR UPDATE SKIP LOCKED
                )
                UPDATE outbox_events o
                SET locked_by = :publisherId,
                    locked_until = now() + make_interval(secs => :lease)
                FROM next
                WHERE o.id = next.id
                RETURNING o.id, o.topic, o.payload::text, o.created_at, o.published_at
                """;
        var p = new MapSqlParameterSource()
                .addValue("publisherId", publisherId)
                .addValue("batch", batch)
                .addValue("lease", leaseSeconds);
        return jdbc.query(sql, p, (rs, i) -> new OutboxEvent(
                rs.getObject("id", UUID.class),
                rs.getString("topic"),
                rs.getString("payload"),
                odt(rs.getObject("created_at", OffsetDateTime.class)),
                odt(rs.getObject("published_at", OffsetDateTime.class))));
    }

    public List<OutboxEvent> claimBatch(int batch) {
        return claimBatch("default-publisher", batch, 30);
    }

    /**
     * Mark the given events as published (set {@code published_at = now()}) and clear lease locks.
     * Called after Kafka acknowledges the send.
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public int markPublished(List<UUID> ids) {
        if (ids.isEmpty()) return 0;
        return jdbc.update(
                "UPDATE outbox_events SET published_at = now(), locked_until = NULL, locked_by = NULL WHERE id IN (:ids)",
                new MapSqlParameterSource("ids", ids));
    }

    // -------------------------------------------------------------------------
    // Consumer idempotency path
    // -------------------------------------------------------------------------

    /**
     * Returns true if this event was already processed (idempotency check).
     * Must be called inside the consumer's transaction (Propagation.MANDATORY).
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public boolean isAlreadyProcessed(UUID eventId) {
        Integer n = jdbc.queryForObject(
                "SELECT count(*) FROM processed_events WHERE event_id = :id",
                new MapSqlParameterSource("id", eventId),
                Integer.class);
        return n != null && n > 0;
    }

    /**
     * Record that this event has been processed.
     * Must be called inside the same transaction as the business update (Propagation.MANDATORY)
     * so the idempotency record and the business change commit together.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public void markProcessed(UUID eventId) {
        jdbc.update(
                "INSERT INTO processed_events (event_id) VALUES (:id) ON CONFLICT DO NOTHING",
                new MapSqlParameterSource("id", eventId));
    }

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    private static java.time.Instant odt(OffsetDateTime t) {
        return t == null ? null : t.toInstant();
    }
}
