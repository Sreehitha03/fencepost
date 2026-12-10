-- base_priority is what the submitter asked for (higher runs first). priority is what claim() sorts by:
-- base_priority plus an aging boost that grows while a job waits, so low-priority work can't starve.
ALTER TABLE jobs
  ADD COLUMN base_priority INT NOT NULL DEFAULT 0 CHECK (base_priority BETWEEN -100 AND 100),
  ADD COLUMN priority      INT NOT NULL DEFAULT 0,
  ADD CONSTRAINT jobs_priority_not_below_base CHECK (priority >= base_priority);

-- Same name as before so the plan test still points at it; the sort order now matches claim().
DROP INDEX idx_jobs_claim;
CREATE INDEX idx_jobs_claim ON jobs (priority DESC, run_at) WHERE status = 'PENDING';
