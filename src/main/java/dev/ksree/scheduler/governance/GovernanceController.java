package dev.ksree.scheduler.governance;

import dev.ksree.scheduler.governance.ApprovalService.ApprovalRequest;
import dev.ksree.scheduler.governance.BudgetService.BudgetView;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/api/v1")
public class GovernanceController {

    public record DecisionRequest(String decider, String reason) {}
    public record SetBudgetRequest(int maxTokens, double maxCostUsd, int maxLlmCalls, int maxToolCalls) {}

    private final ApprovalService approvalService;
    private final BudgetService budgetService;

    public GovernanceController(ApprovalService approvalService, BudgetService budgetService) {
        this.approvalService = approvalService;
        this.budgetService = budgetService;
    }

    @PostMapping("/approvals/{jobId}/approve")
    public ResponseEntity<Map<String, Object>> approve(
            @PathVariable UUID jobId,
            @RequestBody(required = false) DecisionRequest req) {
        String decider = (req == null || req.decider() == null) ? "operator" : req.decider();
        boolean ok = approvalService.approve(jobId, decider);
        if (!ok) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "No pending approval found for job " + jobId);
        }
        return ResponseEntity.ok(Map.of("status", "APPROVED", "jobId", jobId));
    }

    @PostMapping("/approvals/{jobId}/reject")
    public ResponseEntity<Map<String, Object>> reject(
            @PathVariable UUID jobId,
            @RequestBody(required = false) DecisionRequest req) {
        String decider = (req == null || req.decider() == null) ? "operator" : req.decider();
        boolean ok = approvalService.reject(jobId, decider);
        if (!ok) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "No pending approval found for job " + jobId);
        }
        return ResponseEntity.ok(Map.of("status", "REJECTED", "jobId", jobId));
    }

    @GetMapping("/approvals/pending")
    public List<ApprovalRequest> listPendingApprovals() {
        return approvalService.listPending();
    }

    @GetMapping("/workflows/{id}/budget")
    public BudgetView getBudget(@PathVariable UUID id) {
        return budgetService.getBudget(id)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "No budget configured"));
    }

    @PostMapping("/workflows/{id}/budget")
    public ResponseEntity<Map<String, Object>> setBudget(
            @PathVariable UUID id,
            @RequestBody SetBudgetRequest req) {
        budgetService.setBudget(id, req.maxTokens(), req.maxCostUsd(), req.maxLlmCalls(), req.maxToolCalls());
        return ResponseEntity.ok(Map.of("status", "CONFIGURED", "workflowId", id));
    }
}
