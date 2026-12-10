-- Phase 6 Hardening: Outbox Lease Locking & Fencing Hardening
ALTER TABLE outbox_events ADD COLUMN locked_until TIMESTAMPTZ;
ALTER TABLE outbox_events ADD COLUMN locked_by    TEXT;

-- Re-index for unpublished events that are not locked
DROP INDEX idx_outbox_pending;
CREATE INDEX idx_outbox_pending ON outbox_events (created_at)
    WHERE published_at IS NULL;
