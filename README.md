# Policy-Governed Distributed Workflow Engine

A fault-tolerant distributed workflow engine built on **Java 17, Spring Boot, and PostgreSQL 16**. Designed to execute complex Directed Acyclic Graph (DAG) task pipelines, schedule workloads with starvation-free priority aging, survive worker crashes using monotonic fencing tokens, reverse failed distributed workflows via Saga orchestration, and govern AI-agent task execution.

---

## Architecture Overview

```
                      ┌──────────────────────────────────────────┐
                      │            Client / REST API             │
                      └────────────────────┬─────────────────────┘
                                           │
                                           ▼
┌────────────────────────────────────────────────────────────────────────────────────────┐
│                                   PostgreSQL 16                                        │
│  (ACID State Store, Task Leasing, Monotonic Fencing, Outbox & Saga Audit Tables)       │
└───────┬───────────────────────────────┬────────────────────────────────────────┬───────┘
        │                               │                                        │
        ▼ (SKIP LOCKED Claim)           ▼ (Lease-locked Outbox)                  ▼ (HITL Approval)
┌──────────────┐                ┌──────────────┐                        ┌─────────────────┐
│ Worker Pool  │                │    Outbox    │                        │  AI Governance  │
│  (Fenced)    │                │  Publisher   │                        │  & Budget Gate  │
└───────┬──────┘                └───────┬──────┘                        └─────────────────┘
        │                               │ (At-Least-Once Delivery)
        ▼                               ▼
┌──────────────┐                ┌──────────────┐
│ Task Handler │                │ Event Broker │
│ (Idempotent) │                │ (Kafka Seam) │
└──────────────┘                └──────────────┘
```

---

## Core Distributed Systems Capabilities

### 1. Concurrency-Safe Claiming (`FOR UPDATE SKIP LOCKED`)
- Workers claim due batches atomically in a single CTE query using PostgreSQL `FOR UPDATE SKIP LOCKED`.
- Work is executed **outside** any database transaction to prevent holding long-running database connections.
- Empirically verified under high contention: **10,000 concurrent jobs executed across 4 competing workers with zero duplicate claims** (`RaceTest`).

### 2. Zombie-Worker Fencing (Monotonically Increasing Fencing Tokens)
- Tasks are leased with a `lease_expires_at` deadline and an incrementing `fencing_token`.
- Heartbeat threads renew active leases every `lease_seconds / 3`.
- If a worker hangs (e.g. network partition or stop-the-world GC pause) and its lease expires, a background `Reaper` reclaims the task and increments `fencing_token`.
- When the partitioned worker wakes up, its write (`complete` or `fail`) is rejected at the database level (`AND fencing_token = :fencingToken`), preventing stale state corruption (`FencingTest`).

### 3. Transactional Outbox Pattern with Real Apache Kafka Integration
- Solves the dual-write problem: task unblocking and outbox event insertions (`outbox_events`) commit within the exact same database transaction.
- `OutboxPublisher` claims unpublished events using `FOR UPDATE SKIP LOCKED` combined with a `locked_until` lease, ensuring concurrent publisher instances never claim overlapping slices even across network delays (`OutboxPublisherTest`).
- **Apache Kafka Integration:**
  - Production sender: [`KafkaSenderImpl`](src/main/java/dev/ksree/scheduler/messaging/KafkaSenderImpl.java) uses Spring `KafkaTemplate` with `acks=all` broker guarantees.
  - Consumers: [`TaskDispatchConsumer`](src/main/java/dev/ksree/scheduler/messaging/TaskDispatchConsumer.java) and [`SagaCompensationConsumer`](src/main/java/dev/ksree/scheduler/messaging/SagaCompensationConsumer.java) listen on `task.dispatch` and `saga.compensate` with `@KafkaListener`.
  - Verified with real in-JVM Kafka broker in [`KafkaIntegrationTest`](src/test/java/dev/ksree/scheduler/KafkaIntegrationTest.java).

### 4. Saga Orchestration (Reverse-Order Compensation)
- Multi-step distributed transactions register compensations with topological `step_order`.
- When all tasks settle and the workflow transitions to `FAILED` (via task failure, worker crash, or reaper lease expiration), `SagaOrchestrator` walks completed tasks in **strict reverse topological order** and issues compensation events.
- `SagaCompensationConsumer` executes registered compensation actions, marking steps `COMPENSATED` on success or recording errors with bounded retries (`max_comp_attempts`).

### 5. Starvation-Free Priority Scheduling (Aging Algorithm)
- High-priority tasks run first, but low-priority tasks accumulate an aging boost for every 30-second interval spent waiting (`Ager`).
- Empirically and analytically prevents starvation of lower-priority tasks under continuous high-priority traffic (`SchedulingTest` and `docs/adr/0002-priority-and-aging.md`).

### 6. AI & Governance Layer
- **Token & Cost Budgeting:** `BudgetService` enforces token, monetary ($ USD), and call count limits per workflow. Configured with `noRollbackFor` to guarantee spent quotas are committed for auditability before raising `BudgetExceededException`.
- **Pre-Execution Reservation:** `preCheckBudget()` validates estimated costs prior to invocation.
- **Human-In-The-Loop (HITL) Gates:** `ApprovalService` transitions sensitive workflows to `WAITING` and blocks the corresponding task from worker execution until an operator calls `/api/v1/approvals/{jobId}/approve` or `reject`.
- **Model Router:** Dynamically routes requests across models (e.g. Gemini Flash, Claude Sonnet, GPT-4o) balancing latency, cost, and complexity.

### 7. Multi-Tenancy & Observability
- Strict tenant partitioning across workflows, jobs, and worker claim loops.
- `JobRepository.claim()` atomically enforces per-tenant concurrency limits (`max_concurrent_tasks`) inside PostgreSQL's CTE, bypassing saturated tenants.
- `TenantService` provides per-tenant rate limiting and queue depth management.
- Metrics exported via Micrometer to Prometheus (`/actuator/prometheus`) and `/api/v1/metrics/summary`.

---

## Quickstart

### Prerequisites
- Java 17+
- Maven 3.8+
- Docker (optional; Testcontainers starts Postgres 16 automatically if Docker is running, or tests automatically fall back to local native Postgres `scheduler_test`).

### Run Automated Verification Suite
```bash
mvn clean test
```

### Start Local Infrastructure & Application
```bash
# Start Postgres, Kafka (KRaft), Prometheus, and Grafana
docker compose up -d

# Start the Workflow Engine
SPRING_DATASOURCE_URL=jdbc:postgresql://localhost:5432/scheduler SPRING_DATASOURCE_USERNAME=scheduler SPRING_DATASOURCE_PASSWORD=scheduler mvn spring-boot:run
```

Once running, access the **Real-Time Visual Console** in your browser at:
**`http://localhost:8080/`** (Interactive DAG execution visualizer, live state machine transitions, and HITL approval controls).

---

## API Examples

### 1. Submit a DAG Workflow
```bash
curl -X POST http://localhost:8080/api/v1/workflows \
  -H "Content-Type: application/json" \
  -d '{
    "name": "ecommerce-fulfillment",
    "failurePolicy": "SKIP_DESCENDANTS",
    "tasks": [
      {"id": "validate_order", "type": "echo", "priority": 10},
      {"id": "charge_payment", "type": "echo", "priority": 10},
      {"id": "reserve_stock", "type": "echo", "priority": 5},
      {"id": "ship_order", "type": "echo", "priority": 0}
    ],
    "dependencies": [
      ["validate_order", "charge_payment"],
      ["charge_payment", "reserve_stock"],
      ["reserve_stock", "ship_order"]
    ]
  }'
```

### 2. Inspect Workflow State & Audit Trail
```bash
curl http://localhost:8080/api/v1/workflows/<workflow-id>
curl http://localhost:8080/api/v1/workflows/<workflow-id>/tasks
curl http://localhost:8080/api/v1/workflows/<workflow-id>/events
```

### 3. Human-In-The-Loop Approval Gate
```bash
# View pending approvals
curl http://localhost:8080/api/v1/approvals/pending

# Approve action
curl -X POST http://localhost:8080/api/v1/approvals/<job-id>/approve \
  -H "Content-Type: application/json" \
  -d '{"decider": "security-lead@company.com"}'
```

### 4. Operational Metrics
```bash
# Engine summary snapshot
curl http://localhost:8080/api/v1/metrics/summary

# Prometheus scrape endpoint
curl http://localhost:8080/actuator/prometheus
```

---

## Database Migrations

| Migration | Scope |
|---|---|
| `V1__create_jobs.sql` | Base job table, lease timestamps, partial index |
| `V2__lease_index.sql` | Partial claim index |
| `V3__workflows_and_dependencies.sql` | Workflow DAG entities, foreign key constraints |
| `V4__failure_propagation_and_events.sql` | `job_events` append-only audit trail, failure propagation |
| `V5__priority.sql` | Base priority and dynamic aging index |
| `V6__outbox.sql` | `outbox_events` and `processed_events` |
| `V7__saga.sql` | `saga_steps` reverse compensation tracking |
| `V8__workers_and_fencing.sql` | `workers` registry, monotonic `fencing_token` |
| `V9__ai_and_governance.sql` | Token/cost budgets, tool allowlists, approvals |
| `V10__multitenancy.sql` | Tenant isolation, concurrency caps, rate limiting |
| `V11__outbox_leasing_and_fixes.sql` | Leased outbox claiming to eliminate publisher contention |
