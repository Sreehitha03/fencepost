-- Phase 3: Worker Registry & Durable Recovery
CREATE TABLE workers (
    id             TEXT        PRIMARY KEY,
    task_types     TEXT[]      NOT NULL DEFAULT '{}',
    capacity       INT         NOT NULL DEFAULT 1,
    status         TEXT        NOT NULL DEFAULT 'ACTIVE'
                   CHECK (status IN ('ACTIVE', 'DEAD', 'PAUSED')),
    last_heartbeat TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_workers_active ON workers (status, last_heartbeat);

-- Add explicit fencing_token to jobs (increments alongside attempts)
ALTER TABLE jobs ADD COLUMN fencing_token BIGINT NOT NULL DEFAULT 0;
