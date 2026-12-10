package dev.ksree.scheduler;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.ksree.scheduler.DagValidator.Edge;
import dev.ksree.scheduler.WorkflowRepository.TaskSpec;
import dev.ksree.scheduler.WorkflowRepository.TaskView;
import dev.ksree.scheduler.WorkflowRepository.WorkflowView;
import dev.ksree.scheduler.governance.BudgetService;
import dev.ksree.scheduler.governance.BudgetService.BudgetView;
import dev.ksree.scheduler.governance.ModelRouter;
import dev.ksree.scheduler.governance.ModelRouter.Complexity;
import dev.ksree.scheduler.governance.ModelRouter.RouteDecision;
import dev.ksree.scheduler.messaging.SagaCompensationConsumer;
import dev.ksree.scheduler.outbox.OutboxPublisher;
import dev.ksree.scheduler.outbox.OutboxRepository;
import dev.ksree.scheduler.saga.SagaRepository;
import dev.ksree.scheduler.saga.SagaStep;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

/**
 * End-to-end workflow integration tests:
 * <ol>
 *   <li>DAG execution with model routing, budget charging, and transactional outbox assertions.
 *   <li>Multi-step Saga rollback verifying reverse topological compensation order on failure.
 *   <li>Concurrent worker execution measuring per-job duplicate claims and queue-to-start latency.
 * </ol>
 */
class EnterpriseWorkflowUseCaseTest extends PostgresTestBase {

    @Autowired WorkflowRepository workflows;
    @Autowired SagaRepository sagaRepo;
    @Autowired OutboxRepository outbox;
    @Autowired BudgetService budgetService;
    @Autowired ModelRouter modelRouter;
    @Autowired ObjectMapper mapper;

    private final List<String> capturedOutboxEvents = new CopyOnWriteArrayList<>();
    private final List<String> executedCompensations = new CopyOnWriteArrayList<>();

    @BeforeEach
    void setup() {
        jdbc.execute("TRUNCATE outbox_events, processed_events, tool_audit_log CASCADE");
        capturedOutboxEvents.clear();
        executedCompensations.clear();
    }

    private static void awaitTrue(Duration timeout, String description, BooleanSupplier condition)
            throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(100);
        }
        if (!condition.getAsBoolean()) {
            fail("Timed out after " + timeout.toSeconds() + "s waiting for: " + description);
        }
    }

    // -------------------------------------------------------------------------
    // Use Case 1: Order Settlement Pipeline with Budget Enforcement & Outbox
    // -------------------------------------------------------------------------

    @Test
    @DisplayName("Use Case 1: Order Settlement DAG with Model Routing, Budget Charging & Outbox")
    void executeSuccessfulOrderSettlementWorkflow() throws Exception {
        Instant startTime = Instant.now();

        AtomicInteger riskChecks = new AtomicInteger();
        AtomicInteger paymentsCharged = new AtomicInteger();
        AtomicInteger inventoryReserved = new AtomicInteger();
        AtomicInteger ordersFulfilled = new AtomicInteger();
        AtomicReference<UUID> workflowIdRef = new AtomicReference<>();

        JobHandler riskCheckHandler = new JobHandler() {
            @Override public String type() { return "risk_check"; }
            @Override public void handle(Job job) {
                riskChecks.incrementAndGet();
                double amount = job.payload().path("amount").asDouble(250.0);
                Complexity complexity = amount > 1000 ? Complexity.HIGH : Complexity.LOW;
                int estimatedTokens = 1500;
                RouteDecision route = modelRouter.route(complexity, estimatedTokens, 0.01);

                UUID wfId = workflowIdRef.get();
                budgetService.preCheckBudget(wfId, estimatedTokens, route.estimatedCostUsd());
                // Record simulated token & cost spend against the workflow budget
                int actualTokens = 1200;
                double actualCostUsd = (actualTokens / 1000.0) * route.costPer1kTokens();
                budgetService.recordLlmUsage(wfId, actualTokens, actualCostUsd);
            }
        };

        JobHandler paymentHandler = new JobHandler() {
            @Override public String type() { return "charge_payment"; }
            @Override public void handle(Job job) {
                paymentsCharged.incrementAndGet();
            }
        };

        JobHandler inventoryHandler = new JobHandler() {
            @Override public String type() { return "reserve_inventory"; }
            @Override public void handle(Job job) {
                inventoryReserved.incrementAndGet();
            }
        };

        JobHandler fulfillmentHandler = new JobHandler() {
            @Override public String type() { return "fulfill_order"; }
            @Override public void handle(Job job) {
                ordersFulfilled.incrementAndGet();
            }
        };

        Map<String, JobHandler> handlers = Map.of(
                "risk_check", riskCheckHandler,
                "charge_payment", paymentHandler,
                "reserve_inventory", inventoryHandler,
                "fulfill_order", fulfillmentHandler
        );

        UUID wfId = workflows.create("ecommerce-order-98214",
                "SKIP_DESCENDANTS",
                List.of(
                        new TaskSpec("risk_check", "risk_check", mapper.createObjectNode().put("amount", 250.0), 3, 10, null, null),
                        new TaskSpec("charge_payment", "charge_payment", mapper.createObjectNode().put("amount", 250.0), 3, 10, null, "refund_payment"),
                        new TaskSpec("reserve_inventory", "reserve_inventory", mapper.createObjectNode().put("sku", "ITEM-409"), 3, 5, null, "release_inventory"),
                        new TaskSpec("fulfill_order", "fulfill_order", mapper.createObjectNode(), 3, 0, null, null)
                ),
                List.of(
                        new Edge("risk_check", "charge_payment"),
                        new Edge("charge_payment", "reserve_inventory"),
                        new Edge("reserve_inventory", "fulfill_order")
                ),
                "tenant-enterprise");
        workflowIdRef.set(wfId);

        budgetService.setBudget(wfId, 5000, 1.00, 10, 20);

        Worker worker1 = new Worker("worker-ord-1", repo, handlers, 2, 30, 1);
        Worker worker2 = new Worker("worker-ord-2", repo, handlers, 2, 30, 1);
        worker1.start();
        worker2.start();

        try {
            awaitTrue(Duration.ofSeconds(30), "workflow " + wfId + " to reach terminal status", () -> {
                WorkflowView v = workflows.find(wfId).orElseThrow();
                return "SUCCEEDED".equals(v.status()) || "FAILED".equals(v.status());
            });
        } finally {
            worker1.stop();
            worker2.stop();
        }

        long totalDurationMs = Duration.between(startTime, Instant.now()).toMillis();
        WorkflowView view = workflows.find(wfId).orElseThrow();
        assertThat(view.status()).isEqualTo("SUCCEEDED");
        assertThat(riskChecks.get()).isEqualTo(1);
        assertThat(paymentsCharged.get()).isEqualTo(1);
        assertThat(inventoryReserved.get()).isEqualTo(1);
        assertThat(ordersFulfilled.get()).isEqualTo(1);

        List<TaskView> tasks = workflows.tasks(wfId);
        assertThat(tasks).hasSize(4);
        assertThat(tasks).allMatch(t -> "SUCCEEDED".equals(t.status()));

        BudgetView budget = budgetService.getBudget(wfId).orElseThrow();
        assertThat(budget.consumedTokens()).isEqualTo(1200);
        assertThat(budget.consumedLlmCalls()).isEqualTo(1);
        assertThat(budget.consumedCostUsd().doubleValue()).isPositive();
        assertThat(budget.isExceeded()).isFalse();

        // Drain outbox and assert task.dispatch events were emitted for the 3 unblocked child tasks
        new OutboxPublisher(outbox, (topic, payload) -> capturedOutboxEvents.add(topic + ":" + payload), 50, 60_000).tick();
        assertThat(capturedOutboxEvents).hasSize(3);
        assertThat(capturedOutboxEvents).allMatch(e -> e.startsWith("task.dispatch:") && e.contains(wfId.toString()));

        System.out.printf("Use Case 1: wf=%s status=%s durationMs=%d outboxEvents=%d consumedTokens=%d%n",
                wfId, view.status(), totalDurationMs, capturedOutboxEvents.size(), budget.consumedTokens());
    }

    // -------------------------------------------------------------------------
    // Use Case 2: Saga Reverse-Order Compensation on Failure (2 completed steps)
    // -------------------------------------------------------------------------

    @Test
    @DisplayName("Use Case 2: Multi-Step Saga Reverse-Order Rollback on Downstream Failure")
    void executeSagaRollbackOnFailureWorkflow() throws Exception {
        Instant startTime = Instant.now();

        SagaCompensationConsumer sagaConsumer = new SagaCompensationConsumer(mapper, sagaRepo);
        sagaConsumer.registerHandler("refund_payment", (stepId, wfId, jobId, type, payload) ->
                executedCompensations.add(type));
        sagaConsumer.registerHandler("release_inventory", (stepId, wfId, jobId, type, payload) ->
                executedCompensations.add(type));
        sagaConsumer.registerHandler("cancel_shipment", (stepId, wfId, jobId, type, payload) ->
                executedCompensations.add(type));

        JobHandler inventoryHandler = new JobHandler() {
            @Override public String type() { return "reserve_inventory"; }
            @Override public void handle(Job job) {}
        };

        JobHandler paymentHandler = new JobHandler() {
            @Override public String type() { return "charge_payment"; }
            @Override public void handle(Job job) {}
        };

        JobHandler failingShipmentHandler = new JobHandler() {
            @Override public String type() { return "create_shipment"; }
            @Override public void handle(Job job) {
                throw new RuntimeException("Carrier API unavailable");
            }
        };

        JobHandler notifyHandler = new JobHandler() {
            @Override public String type() { return "notify_customer"; }
            @Override public void handle(Job job) {
                throw new AssertionError("notify_customer must never run after upstream failure");
            }
        };

        Map<String, JobHandler> handlers = Map.of(
                "reserve_inventory", inventoryHandler,
                "charge_payment", paymentHandler,
                "create_shipment", failingShipmentHandler,
                "notify_customer", notifyHandler
        );

        // 4-step DAG: reserve_inventory (step 0) -> charge_payment (step 1) -> create_shipment (step 2, fails) -> notify_customer (skipped)
        UUID wfId = workflows.create("saga-rollback-demo",
                "SKIP_DESCENDANTS",
                List.of(
                        new TaskSpec("reserve_inventory", "reserve_inventory", mapper.createObjectNode(), 3, 10, null, "release_inventory"),
                        new TaskSpec("charge_payment", "charge_payment", mapper.createObjectNode(), 3, 10, null, "refund_payment"),
                        new TaskSpec("create_shipment", "create_shipment", mapper.createObjectNode(), 1, 5, null, "cancel_shipment"),
                        new TaskSpec("notify_customer", "notify_customer", mapper.createObjectNode(), 3, 0, null, null)
                ),
                List.of(
                        new Edge("reserve_inventory", "charge_payment"),
                        new Edge("charge_payment", "create_shipment"),
                        new Edge("create_shipment", "notify_customer")
                ),
                "tenant-enterprise");

        Worker worker = new Worker("worker-saga-1", repo, handlers, 2, 30, 0);
        worker.start();

        try {
            awaitTrue(Duration.ofSeconds(30), "workflow " + wfId + " to settle as FAILED", () ->
                    "FAILED".equals(workflows.find(wfId).orElseThrow().status()));
        } finally {
            worker.stop();
        }

        long totalDurationMs = Duration.between(startTime, Instant.now()).toMillis();

        WorkflowView view = workflows.find(wfId).orElseThrow();
        assertThat(view.status()).isEqualTo("FAILED");

        List<TaskView> tasks = workflows.tasks(wfId);
        TaskView invTask = tasks.stream().filter(t -> "reserve_inventory".equals(t.key())).findFirst().orElseThrow();
        TaskView payTask = tasks.stream().filter(t -> "charge_payment".equals(t.key())).findFirst().orElseThrow();
        TaskView shipTask = tasks.stream().filter(t -> "create_shipment".equals(t.key())).findFirst().orElseThrow();
        TaskView notifyTask = tasks.stream().filter(t -> "notify_customer".equals(t.key())).findFirst().orElseThrow();

        assertThat(invTask.status()).isEqualTo("SUCCEEDED");
        assertThat(payTask.status()).isEqualTo("SUCCEEDED");
        assertThat(shipTask.status()).isEqualTo("DEAD");
        assertThat(notifyTask.status()).isEqualTo("SKIPPED");

        // Drain Outbox and run SagaCompensationConsumer
        List<String> compPayloads = new ArrayList<>();
        new OutboxPublisher(outbox, (topic, payload) -> {
            if ("saga.compensate".equals(topic)) {
                compPayloads.add(payload);
                sagaConsumer.onCompensate(payload);
            }
        }, 50, 60_000).tick();

        // Both succeeded steps must be compensated in strict reverse order: step 1 (refund_payment) then step 0 (release_inventory)
        assertThat(compPayloads).hasSize(2);
        assertThat(compPayloads.get(0)).contains("refund_payment");
        assertThat(compPayloads.get(1)).contains("release_inventory");
        assertThat(executedCompensations).containsExactly("refund_payment", "release_inventory");

        List<SagaStep> sagaSteps = sagaRepo.findAll(wfId);
        assertThat(sagaSteps).hasSize(3);
        SagaStep invStep = sagaSteps.stream().filter(s -> "release_inventory".equals(s.compensationType())).findFirst().orElseThrow();
        SagaStep payStep = sagaSteps.stream().filter(s -> "refund_payment".equals(s.compensationType())).findFirst().orElseThrow();
        SagaStep shipStep = sagaSteps.stream().filter(s -> "cancel_shipment".equals(s.compensationType())).findFirst().orElseThrow();
        assertThat(invStep.status()).isEqualTo("COMPENSATED");
        assertThat(payStep.status()).isEqualTo("COMPENSATED");
        assertThat(shipStep.status()).isEqualTo("PENDING");

        System.out.printf("Use Case 2: wf=%s status=%s compensations=%s durationMs=%d%n",
                wfId, view.status(), executedCompensations, totalDurationMs);
    }

    // -------------------------------------------------------------------------
    // Use Case 3: Concurrent Workers — Measured Duplicate Claims & Queue-to-Start Latency
    // -------------------------------------------------------------------------

    @Test
    @DisplayName("Use Case 3: Concurrent Workers (Measured Duplicate Claims & Queue-to-Start Latency)")
    void highConcurrencyBenchmark() throws Exception {
        final int TOTAL_JOBS = 200;
        final int WORKER_COUNT = 4;
        final int CONCURRENCY_PER_WORKER = 4;

        AtomicInteger executedCount = new AtomicInteger(0);
        Map<UUID, AtomicInteger> jobRuns = new ConcurrentHashMap<>();
        List<Long> queueWaitMs = new CopyOnWriteArrayList<>();

        JobHandler fastHandler = new JobHandler() {
            @Override public String type() { return "benchmark_task"; }
            @Override public void handle(Job job) {
                long submitTs = job.payload().path("submitTs").asLong(System.currentTimeMillis());
                queueWaitMs.add(Math.max(0L, System.currentTimeMillis() - submitTs));
                jobRuns.computeIfAbsent(job.id(), k -> new AtomicInteger()).incrementAndGet();
                executedCount.incrementAndGet();
            }
        };

        // Start workers first so each job's latency reflects pickup + queue wait rather than worker startup
        List<Worker> workers = new ArrayList<>();
        for (int i = 0; i < WORKER_COUNT; i++) {
            Worker w = new Worker("bench-w" + i, repo, Map.of("benchmark_task", fastHandler),
                    CONCURRENCY_PER_WORKER, 30, 1);
            workers.add(w);
            w.start();
        }

        long runStart = System.currentTimeMillis();
        try {
            for (int i = 0; i < TOTAL_JOBS; i++) {
                long jobSubmitTs = System.currentTimeMillis();
                repo.submit("benchmark-queue", "benchmark_task",
                        mapper.createObjectNode().put("submitTs", jobSubmitTs).put("idx", i),
                        null, 3, i % 10, "tenant-benchmark");
            }

            awaitTrue(Duration.ofSeconds(60), TOTAL_JOBS + " jobs to finish", () -> {
                Integer succeeded = jdbc.queryForObject(
                        "SELECT count(*) FROM jobs WHERE type = 'benchmark_task' AND status = 'SUCCEEDED'",
                        Integer.class);
                return succeeded != null && succeeded == TOTAL_JOBS;
            });
        } finally {
            for (Worker w : workers) {
                w.stop();
            }
        }
        long runEnd = System.currentTimeMillis();

        long duplicateClaims = jobRuns.values().stream().filter(c -> c.get() > 1).count();
        assertThat(executedCount.get()).isEqualTo(TOTAL_JOBS);
        assertThat(jobRuns).hasSize(TOTAL_JOBS);
        assertThat(duplicateClaims).isZero();

        long runDurationMs = Math.max(1, runEnd - runStart);
        double throughput = (executedCount.get() * 1000.0) / runDurationMs;
        Collections.sort(queueWaitMs);
        long p50 = queueWaitMs.get((int) (queueWaitMs.size() * 0.50));
        long p95 = queueWaitMs.get((int) (queueWaitMs.size() * 0.95));
        long p99 = queueWaitMs.get((int) (queueWaitMs.size() * 0.99));

        System.out.printf("Use Case 3: jobs=%d/%d workers=%dx%d durationMs=%d throughput=%.2f/s "
                        + "queueWaitMs(p50=%d,p95=%d,p99=%d) duplicateClaims=%d%n",
                executedCount.get(), TOTAL_JOBS, WORKER_COUNT, CONCURRENCY_PER_WORKER,
                runDurationMs, throughput, p50, p95, p99, duplicateClaims);
    }
}
