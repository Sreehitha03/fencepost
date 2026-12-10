# ADR 0001: Failure propagation and workflow status

Status: accepted

## Context

A workflow task can reach `DEAD` (retries exhausted, or its lease kept expiring). Its descendants are
`BLOCKED` waiting for a parent that will now never succeed. Left alone they stay `BLOCKED` forever, and the
workflow never finishes.

## Decision

1. **`BLOCKED` and `SKIPPED` are different states.** `BLOCKED` means "waiting, may still run".
   `SKIPPED` means "will never run". Operators and dashboards must be able to tell a stuck workflow from a
   failed one, and the scheduler must be able to ignore finished tasks without guessing.
2. **Skip eagerly, in the transaction that kills the task.** When a task goes `DEAD`, every descendant that is
   still `BLOCKED` becomes `SKIPPED` in the same transaction (recursive CTE over `task_dependencies`).
   A child with several parents is skipped as soon as ANY parent is `DEAD`, even if the others are still running.
3. **Only `BLOCKED` rows are ever skipped.** `SUCCEEDED` and `RUNNING` tasks are never modified. The unblock step
   also only touches `BLOCKED` rows and requires all parents `SUCCEEDED`, so a skipped task cannot be revived.
   A database trigger makes `SUCCEEDED` and `SKIPPED` final as a last line of defence.
4. **Failure policy is per workflow.** `SKIP_DESCENDANTS` (default): independent branches keep running.
   `FAIL_FAST`: every task that has not started (`BLOCKED` or `PENDING`) is skipped; running tasks finish.
5. **Workflow status.** Stored: `RUNNING`, `SUCCEEDED`, `FAILED`, `CANCELLED`. A workflow becomes terminal only
   when no task is `BLOCKED`, `PENDING` or `RUNNING`: `FAILED` if any task is `DEAD`, otherwise `SUCCEEDED`.
   This holds for both policies, so a failed workflow never reports `FAILED` while a task is still executing.
   `WAITING` (nothing running, everything left is in retry backoff or delayed) is derived when reading, not stored.
   `CANCELLED` is reserved for an explicit cancel (not built yet) and is never overwritten.
6. **Concurrency.** Two tasks finishing at once would each see the other as unfinished under READ COMMITTED.
   Children are locked before the unblock check, and the workflow row is locked before it is settled.
   Lock order is always job rows (by id), then the workflow row. Locks are `FOR NO KEY UPDATE` because the
   `job_events` foreign keys take `KEY SHARE` locks that `FOR UPDATE` would conflict with.
7. **Audit.** Every transition of a workflow task is written to the append-only `job_events` table in the same
   transaction (a trigger rejects `UPDATE` and `DELETE`).

## Consequences

- Skipped tasks keep a `last_error` saying which upstream task caused it.
- Duplicate failure reports are harmless: the fenced update matches no row, so nothing runs twice.
- Eager skipping writes one row per descendant on failure. Fine for normal DAG sizes; a very wide DAG would pay
  that cost inside the failing task's transaction.
- Event ids come from a sequence, so concurrent transactions can commit out of id order. Paging by `after=<id>`
  could therefore miss a late-committing event; acceptable for an audit view, not for an exactly-once consumer.
- No compensation (saga) yet: tasks that already succeeded stay `SUCCEEDED` when a later task fails.

## Alternatives rejected

- **Leave descendants `BLOCKED` and time the workflow out.** Slow, and hides the real cause.
- **Derive "skipped" at read time.** Every query that decides what can run would need the same recursive check.
- **Mark the workflow `FAILED` the moment any task dies.** It would report a terminal state while branches
  are still running, and the final state could still change.
