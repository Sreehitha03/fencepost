-- Phase 1A: Transactional Outbox
-- outbox_events: written in the same transaction as the state change that produced the event.
-- A publisher claims pending rows with SKIP LOCKED, forwards them to Kafka, then marks them published.
CREATE TABLE outbox_events (
    id           UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    topic        TEXT        NOT NULL,
    payload      JSONB       NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ
);

-- Partial index: only unpublished rows are interesting to the publisher.
CREATE INDEX idx_outbox_pending ON outbox_events (created_at)
    WHERE published_at IS NULL;

-- processed_events: idempotency store written atomically with the business update.
-- A consumer that sees event_id already here skips the update and ACKs without side effects.
CREATE TABLE processed_events (
    event_id     UUID        PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
