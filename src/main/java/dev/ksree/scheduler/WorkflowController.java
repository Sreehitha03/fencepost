package dev.ksree.scheduler;

import com.fasterxml.jackson.databind.JsonNode;
import dev.ksree.scheduler.DagValidator.Edge;
import dev.ksree.scheduler.WorkflowRepository.EventView;
import dev.ksree.scheduler.WorkflowRepository.TaskSpec;
import dev.ksree.scheduler.WorkflowRepository.TaskView;
import dev.ksree.scheduler.WorkflowRepository.WorkflowView;
import java.net.URI;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/api/v1/workflows")
public class WorkflowController {

    public record TaskRequest(String id, String type, JsonNode payload, Integer maxAttempts,
                              Integer priority, Instant runAt, String compensationType) {
        public TaskRequest(String id, String type, JsonNode payload, Integer maxAttempts,
                          Integer priority, Instant runAt) {
            this(id, type, payload, maxAttempts, priority, runAt, null);
        }
    }

    /** dependencies are [before, after] pairs: "after" starts only once "before" has succeeded. */
    public record CreateRequest(String name, String failurePolicy, List<TaskRequest> tasks,
                                List<List<String>> dependencies, String tenantId) {
        public CreateRequest(String name, String failurePolicy, List<TaskRequest> tasks,
                             List<List<String>> dependencies) {
            this(name, failurePolicy, tasks, dependencies, "default");
        }
    }

    static class BadRequest extends RuntimeException {
        BadRequest(String message) {
            super(message);
        }
    }

    private final WorkflowRepository workflows;

    public WorkflowController(WorkflowRepository workflows) {
        this.workflows = workflows;
    }

    @PostMapping
    public ResponseEntity<Map<String, Object>> create(@RequestBody CreateRequest req) {
        if (req.name() == null || req.name().isBlank()) {
            throw new BadRequest("name is required");
        }
        String policy = req.failurePolicy() == null ? WorkflowRepository.DEFAULT_POLICY : req.failurePolicy();
        if (!WorkflowRepository.POLICIES.contains(policy)) {
            throw new BadRequest("failurePolicy must be one of " + WorkflowRepository.POLICIES);
        }
        if (req.tasks() == null || req.tasks().isEmpty()) {
            throw new BadRequest("tasks must not be empty");
        }

        List<TaskSpec> tasks = new ArrayList<>();
        for (TaskRequest t : req.tasks()) {
            if (t == null || t.id() == null || t.id().isBlank()) {
                throw new BadRequest("every task needs an id");
            }
            if (t.type() == null || t.type().isBlank()) {
                throw new BadRequest("task '" + t.id() + "' needs a type");
            }
            if (t.maxAttempts() != null && t.maxAttempts() < 1) {
                throw new BadRequest("task '" + t.id() + "': maxAttempts must be >= 1");
            }
            if (t.priority() != null
                    && (t.priority() < JobRepository.MIN_PRIORITY || t.priority() > JobRepository.MAX_PRIORITY)) {
                throw new BadRequest("task '" + t.id() + "': priority must be between "
                        + JobRepository.MIN_PRIORITY + " and " + JobRepository.MAX_PRIORITY);
            }
            tasks.add(new TaskSpec(t.id(), t.type(), t.payload(), t.maxAttempts(), t.priority(), t.runAt(), t.compensationType()));
        }

        List<Edge> edges = new ArrayList<>();
        if (req.dependencies() != null) {
            for (List<String> pair : req.dependencies()) {
                if (pair == null || pair.size() != 2 || pair.get(0) == null || pair.get(1) == null) {
                    throw new BadRequest("each dependency must be a [before, after] pair");
                }
                edges.add(new Edge(pair.get(0), pair.get(1)));
            }
        }

        UUID id = workflows.create(req.name(), policy, tasks, edges, req.tenantId()); // throws InvalidDagException on a bad graph
        return ResponseEntity.created(URI.create("/api/v1/workflows/" + id))
                .body(Map.of("id", id, "status", "RUNNING"));
    }

    @PostMapping("/{id}/execute")
    public ResponseEntity<Map<String, Object>> execute(@PathVariable UUID id) {
        requireExists(id);
        WorkflowView wf = workflows.find(id).orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND));
        return ResponseEntity.ok(Map.of("id", wf.id(), "status", wf.status()));
    }

    @GetMapping("/{id}")
    public WorkflowView get(@PathVariable UUID id) {
        return workflows.find(id).orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND));
    }

    @GetMapping("/{id}/tasks")
    public List<TaskView> tasks(@PathVariable UUID id) {
        requireExists(id);
        return workflows.tasks(id);
    }

    @GetMapping("/{id}/events")
    public List<EventView> events(@PathVariable UUID id,
                                  @RequestParam(defaultValue = "0") long after,
                                  @RequestParam(defaultValue = "200") int limit) {
        requireExists(id);
        return workflows.events(id, Math.max(after, 0), Math.min(Math.max(limit, 1), 1000));
    }

    private void requireExists(UUID id) {
        if (!workflows.exists(id)) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND);
        }
    }

    @ExceptionHandler({BadRequest.class, InvalidDagException.class})
    public ResponseEntity<Map<String, String>> badRequest(RuntimeException e) {
        return ResponseEntity.badRequest().body(Map.of("error", e.getMessage()));
    }
}
