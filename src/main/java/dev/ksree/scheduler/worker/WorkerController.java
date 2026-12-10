package dev.ksree.scheduler.worker;

import dev.ksree.scheduler.worker.WorkerRegistry.WorkerInfo;
import java.util.List;
import java.util.Map;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/api/v1/workers")
public class WorkerController {

    public record RegisterRequest(String id, List<String> taskTypes, Integer capacity) {}

    private final WorkerRegistry registry;

    public WorkerController(WorkerRegistry registry) {
        this.registry = registry;
    }

    @PostMapping("/register")
    public ResponseEntity<Map<String, Object>> register(@RequestBody RegisterRequest req) {
        if (req.id() == null || req.id().isBlank()) {
            return ResponseEntity.badRequest().body(Map.of("error", "worker id is required"));
        }
        int cap = (req.capacity() == null || req.capacity() < 1) ? 1 : req.capacity();
        registry.register(req.id(), req.taskTypes(), cap);
        return ResponseEntity.ok(Map.of("status", "REGISTERED", "workerId", req.id()));
    }

    @PatchMapping("/{id}/heartbeat")
    public ResponseEntity<Map<String, Object>> heartbeat(@PathVariable String id) {
        boolean ok = registry.heartbeat(id);
        if (!ok) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Worker not found");
        }
        return ResponseEntity.ok(Map.of("status", "ACTIVE", "workerId", id));
    }

    @GetMapping
    public List<WorkerInfo> listActive() {
        return registry.listActive();
    }

    @GetMapping("/{id}")
    public WorkerInfo get(@PathVariable String id) {
        return registry.find(id)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Worker not found"));
    }
}
