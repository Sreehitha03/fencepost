-- Phase 5: Multi-Tenancy
ALTER TABLE workflows ADD COLUMN tenant_id TEXT NOT NULL DEFAULT 'default';
ALTER TABLE workers   ADD COLUMN tenant_id TEXT NOT NULL DEFAULT 'default';
ALTER TABLE jobs      ADD COLUMN tenant_id TEXT NOT NULL DEFAULT 'default';

CREATE TABLE tenant_policies (
    tenant_id            TEXT        PRIMARY KEY,
    max_concurrent_tasks INT         NOT NULL DEFAULT 10,
    rate_limit_rps       INT         NOT NULL DEFAULT 100,
    max_queued_tasks     INT         NOT NULL DEFAULT 1000,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_jobs_tenant ON jobs (tenant_id, status);
CREATE INDEX idx_workflows_tenant ON workflows (tenant_id, status);
