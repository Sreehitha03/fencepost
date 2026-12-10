CREATE TABLE jobs (
  id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  queue            TEXT        NOT NULL DEFAULT 'default',
  type             TEXT        NOT NULL,
  payload          JSONB       NOT NULL DEFAULT '{}',
  status           TEXT        NOT NULL DEFAULT 'PENDING'
                   CHECK (status IN ('PENDING','RUNNING','SUCCEEDED','DEAD')),
  run_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
  attempts         INT         NOT NULL DEFAULT 0,
  max_attempts     INT         NOT NULL DEFAULT 5,
  locked_by        TEXT,
  lease_expires_at TIMESTAMPTZ,
  last_error       TEXT,
  idempotency_key  TEXT UNIQUE,
  created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
  finished_at      TIMESTAMPTZ
);

-- Partial index: only pending rows, so claiming stays fast as history grows
CREATE INDEX idx_jobs_claim ON jobs (run_at) WHERE status = 'PENDING';
