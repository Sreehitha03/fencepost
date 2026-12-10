-- Phase 1B: Saga compensation
--
-- saga_steps: one row per task in a workflow that participates in compensation.
-- step_order determines the execution order of forward steps.
-- Compensation runs in REVERSE step_order.
--
-- Status flow:
--   PENDING  → COMPLETED  (forward action succeeded)
--   COMPLETED→ COMPENSATING → COMPENSATED (undo triggered and confirmed)
--   COMPENSATING → COMP_FAILED (undo failed and exhausted max attempts)

CREATE TABLE saga_steps (
    id                 UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    workflow_id        UUID        NOT NULL REFERENCES workflows(id) ON DELETE CASCADE,
    job_id             UUID        NOT NULL REFERENCES jobs(id)      ON DELETE CASCADE,
    step_order         INT         NOT NULL,  -- lower = ran first, compensated last
    compensation_type  TEXT        NOT NULL,  -- handler key the compensating worker looks up
    status             TEXT        NOT NULL DEFAULT 'PENDING'
                       CHECK (status IN ('PENDING','COMPLETED','COMPENSATING','COMPENSATED','COMP_FAILED')),
    attempts           INT         NOT NULL DEFAULT 0,
    max_comp_attempts  INT         NOT NULL DEFAULT 3,
    last_error         TEXT,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (workflow_id, job_id)
);

CREATE INDEX idx_saga_steps_workflow ON saga_steps (workflow_id, step_order DESC);
