-- SKIPPED = permanently prevented from running because an upstream task is DEAD (or the workflow failed fast).
-- BLOCKED = still waiting for dependencies that may yet succeed. The two are never the same thing.
ALTER TABLE jobs DROP CONSTRAINT jobs_status_check;
ALTER TABLE jobs ADD CONSTRAINT jobs_status_check
  CHECK (status IN ('BLOCKED','PENDING','RUNNING','SUCCEEDED','DEAD','SKIPPED'));

-- Safety net below the application code: a finished-for-good job can never move again,
-- so no bug can turn a SKIPPED descendant back into PENDING or un-succeed a SUCCEEDED task.
-- (DEAD is deliberately not listed: a future operator "retry" is allowed to requeue it.)
CREATE FUNCTION jobs_final_status() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  RAISE EXCEPTION 'job % is % and cannot become %', OLD.id, OLD.status, NEW.status;
END $$;

CREATE TRIGGER jobs_final_status
  BEFORE UPDATE OF status ON jobs
  FOR EACH ROW
  WHEN (OLD.status IN ('SUCCEEDED','SKIPPED') AND NEW.status IS DISTINCT FROM OLD.status)
  EXECUTE FUNCTION jobs_final_status();

-- failure_policy: SKIP_DESCENDANTS (default) lets independent branches keep running;
-- FAIL_FAST skips everything that has not started yet.
-- WAITING is reserved for stored waits (human approval, Phase 4); retry-waiting is derived at read time.
ALTER TABLE workflows ADD COLUMN failure_policy TEXT NOT NULL DEFAULT 'SKIP_DESCENDANTS'
  CHECK (failure_policy IN ('SKIP_DESCENDANTS','FAIL_FAST'));
ALTER TABLE workflows DROP CONSTRAINT workflows_status_check;
ALTER TABLE workflows ADD CONSTRAINT workflows_status_check
  CHECK (status IN ('RUNNING','WAITING','SUCCEEDED','FAILED','CANCELLED'));

-- Append-only audit trail. job_id is NULL for workflow-level events.
CREATE TABLE job_events (
  id          BIGSERIAL PRIMARY KEY,
  workflow_id UUID        REFERENCES workflows(id),
  job_id      UUID        REFERENCES jobs(id),
  event_type  TEXT        NOT NULL,
  attempt     INT,
  worker_id   TEXT,
  detail      TEXT,
  created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_job_events_workflow ON job_events (workflow_id, id);
CREATE INDEX idx_job_events_job ON job_events (job_id, id);

CREATE FUNCTION job_events_append_only() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  RAISE EXCEPTION 'job_events is append-only (% rejected)', TG_OP;
END $$;

CREATE TRIGGER job_events_append_only
  BEFORE UPDATE OR DELETE ON job_events
  FOR EACH ROW EXECUTE FUNCTION job_events_append_only();
