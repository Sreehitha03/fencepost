-- A workflow is a group of jobs plus dependency edges between them.
CREATE TABLE workflows (
  id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  name        TEXT        NOT NULL,
  status      TEXT        NOT NULL DEFAULT 'RUNNING'
              CHECK (status IN ('RUNNING','SUCCEEDED','FAILED')),
  created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
  finished_at TIMESTAMPTZ
);

ALTER TABLE jobs
  ADD COLUMN workflow_id UUID REFERENCES workflows(id) ON DELETE CASCADE,
  ADD COLUMN task_key    TEXT;

-- BLOCKED = waiting on dependencies. idx_jobs_claim only covers PENDING, so claim() never sees BLOCKED rows.
ALTER TABLE jobs DROP CONSTRAINT jobs_status_check;
ALTER TABLE jobs ADD CONSTRAINT jobs_status_check
  CHECK (status IN ('BLOCKED','PENDING','RUNNING','SUCCEEDED','DEAD'));

-- task_key is unique inside one workflow; plain (non-workflow) jobs are unaffected
CREATE UNIQUE INDEX uq_jobs_workflow_task ON jobs (workflow_id, task_key) WHERE workflow_id IS NOT NULL;

-- job_id can only start after depends_on_job_id has SUCCEEDED
CREATE TABLE task_dependencies (
  job_id            UUID NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
  depends_on_job_id UUID NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
  PRIMARY KEY (job_id, depends_on_job_id),
  CHECK (job_id <> depends_on_job_id)
);

-- "which children does this finished job unblock?" looks up by parent
CREATE INDEX idx_task_deps_parent ON task_dependencies (depends_on_job_id);
