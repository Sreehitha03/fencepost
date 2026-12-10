-- Reaper and heartbeat only ever look at RUNNING rows
CREATE INDEX idx_jobs_lease ON jobs (lease_expires_at) WHERE status = 'RUNNING';
