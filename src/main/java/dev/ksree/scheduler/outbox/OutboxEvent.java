package dev.ksree.scheduler.outbox;

import java.time.Instant;
import java.util.UUID;

/**
 * A row in {@code outbox_events}.
 * Written in the same transaction as the business state change; read by {@link OutboxPublisher}.
 */
public record OutboxEvent(UUID id, String topic, String payload, Instant createdAt, Instant publishedAt) {}
