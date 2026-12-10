# ADR 0002: Priority scheduling with aging

Status: accepted

## Context

`claim()` handed out the job with the earliest `run_at` (FIFO). Urgent work had no way to jump the queue.
Plain priority fixes that but lets a steady stream of high-priority jobs starve everything below it.

## Decision

1. **The scheduler is the `claim()` query.** With Postgres-only dispatch there is no separate scheduler service.
   `claim()` orders by `priority DESC, run_at`: highest priority first, oldest first within a priority.
   FIFO is just the case where every job has the same priority.
2. **Two columns.** `base_priority` is what the submitter asked for (-100..100, default 0) and is never changed.
   `priority` is what `claim()` sorts by: the base plus an aging boost. A CHECK keeps `priority >= base_priority`.
3. **Aging is stateless and idempotent.** A PENDING job that has been eligible for N whole steps (default 30 s)
   gets `priority = base_priority + min(maxBoost, N)`. The ager only ever raises a job to the formula's value
   for "now", so running it twice, or from every worker process, does no harm. It runs every 10 s, 1000 jobs at a time.
4. **Max boost defaults to 200, the whole priority range.** This is what makes the guarantee real:
   a job that has waited `(q - p) * step` seconds outranks every *new* arrival of base priority `q`
   (ties go to the older job). So the wait is bounded by `(q_max - p) * step` plus the jobs already ahead of it.
   With a smaller cap, work more than that many levels below a constant high-priority stream can still starve.
5. **Waiting starts when a job becomes eligible.** When a workflow task is unblocked its `run_at` becomes
   `GREATEST(run_at, now())`. Otherwise a task that sat `BLOCKED` for an hour would look like it had waited an hour
   and be boosted straight away. A task with a later start time (`runAt`) keeps it: delayed start means "not before".
6. **Delayed start** is the existing `run_at <= now()` filter, now settable per workflow task (`runAt`).

## Measured (Postgres 16, in a sandbox, not your laptop; treat as order of magnitude)

Policy comparison, 60 ticks, one job served per tick, 20 low-priority jobs queued at t=0, one high-priority job
arriving per tick (so demand exceeds capacity). `SchedulingTest.comparePolicies` prints the same table.

| policy   | low done | low max wait | low oldest still waiting | high done | high max wait | high avg wait |
|----------|---------:|-------------:|-------------------------:|----------:|--------------:|--------------:|
| FIFO     | 20       | 20           | 0                        | 40        | 20            | 20.0          |
| PRIORITY | 0        | 0            | 60                       | 60        | 0             | 0.0           |
| AGING    | 20       | 29           | 0                        | 40        | 20            | 15.5          |

- Plain priority starves the low-priority jobs completely (none served in 60 ticks).
- Aging serves all of them, and high-priority jobs wait less on average than under FIFO, but not zero:
  aging deliberately trades some high-priority latency for a bounded low-priority wait.
- With 100k due PENDING jobs: `claim(10)` about 12 ms, one ager batch of 1000 about 31 ms.
  With 100k future-dated priority-100 jobs ahead in the index: `claim(10)` about 13 ms.

## Consequences

- Aging cost is proportional to the number of due PENDING jobs older than one step, once per tick per process.
  The index is `(priority DESC, run_at)`, so the ager scans rather than range-seeks on `run_at`. Fine at the sizes
  measured; a much deeper queue would want a dedicated candidate index or a longer tick.
- The old `(run_at)` index was replaced, not kept alongside: one partial index on PENDING rows, so no extra write cost.
- A retried job keeps whatever boost it had earned; aging only raises priorities, never lowers them.
- Not preemptive: a running low-priority job is never interrupted for a high-priority one.
- No fairness between tenants or queues yet; priority is global.

## Alternatives rejected

- **Compute `priority + waited / step` inside `ORDER BY`.** Smoother, but the expression can't use the index, so every
  claim would sort all pending rows.
- **A separate scheduler service dispatching to workers.** It would add a second place that decides who runs what,
  for no benefit while workers already claim straight from Postgres.
- **Cap the boost at a small number.** Simple, but it only prevents starvation between nearby priorities.
