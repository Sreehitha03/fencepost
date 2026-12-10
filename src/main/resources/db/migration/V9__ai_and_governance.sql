-- Phase 4: AI & Governance Layer
CREATE TABLE ai_task_metadata (
    job_id            UUID          PRIMARY KEY REFERENCES jobs(id) ON DELETE CASCADE,
    model             TEXT          NOT NULL,
    prompt_tokens     INT           NOT NULL DEFAULT 0,
    completion_tokens INT           NOT NULL DEFAULT 0,
    total_tokens      INT           NOT NULL DEFAULT 0,
    latency_ms        INT           NOT NULL DEFAULT 0,
    cost_usd          NUMERIC(10,6) NOT NULL DEFAULT 0.0,
    created_at        TIMESTAMPTZ   NOT NULL DEFAULT now()
);

CREATE TABLE tool_audit_log (
    id          UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    job_id      UUID        NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    workflow_id UUID        REFERENCES workflows(id) ON DELETE CASCADE,
    tool_name   TEXT        NOT NULL,
    arguments   JSONB       NOT NULL DEFAULT '{}',
    result      JSONB,
    status      TEXT        NOT NULL DEFAULT 'EXECUTED'
                CHECK (status IN ('EXECUTED', 'REJECTED', 'PENDING_APPROVAL')),
    approved_by TEXT,
    executed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE workflow_budgets (
    workflow_id         UUID          PRIMARY KEY REFERENCES workflows(id) ON DELETE CASCADE,
    max_tokens          INT           NOT NULL DEFAULT 50000,
    max_cost_usd        NUMERIC(10,4) NOT NULL DEFAULT 5.0000,
    max_llm_calls       INT           NOT NULL DEFAULT 10,
    max_tool_calls      INT           NOT NULL DEFAULT 20,
    consumed_tokens     INT           NOT NULL DEFAULT 0,
    consumed_cost_usd   NUMERIC(10,4) NOT NULL DEFAULT 0.0000,
    consumed_llm_calls  INT           NOT NULL DEFAULT 0,
    consumed_tool_calls INT           NOT NULL DEFAULT 0
);

CREATE TABLE approvals (
    id          UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    workflow_id UUID        NOT NULL REFERENCES workflows(id) ON DELETE CASCADE,
    job_id      UUID        NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    action_name TEXT        NOT NULL,
    arguments   JSONB       NOT NULL DEFAULT '{}',
    status      TEXT        NOT NULL DEFAULT 'PENDING'
                CHECK (status IN ('PENDING', 'APPROVED', 'REJECTED')),
    decided_by  TEXT,
    decided_at  TIMESTAMPTZ,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (job_id)
);
