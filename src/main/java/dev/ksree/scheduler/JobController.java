package dev.ksree.scheduler;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/jobs")
public class JobController {

    public record SubmitRequest(String type, JsonNode payload, String queue, Instant runAt, Integer maxAttempts,
                                Integer priority) {
    }

    private final JobRepository repo;

    public JobController(JobRepository repo) {
        this.repo = repo;
    }

    @PostMapping
    public ResponseEntity<Map<String, UUID>> submit(@RequestBody SubmitRequest req) {
        if (req.type() == null || req.type().isBlank()) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "type is required");
        }
        if (req.maxAttempts() != null && req.maxAttempts() < 1) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "maxAttempts must be >= 1");
        }
        if (req.priority() != null
                && (req.priority() < JobRepository.MIN_PRIORITY || req.priority() > JobRepository.MAX_PRIORITY)) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "priority must be between "
                    + JobRepository.MIN_PRIORITY + " and " + JobRepository.MAX_PRIORITY);
        }
        UUID id = repo.submit(req.queue(), req.type(), req.payload(), req.runAt(), req.maxAttempts(), req.priority());
        return ResponseEntity.status(HttpStatus.CREATED).body(Map.of("id", id));
    }

    @GetMapping("/{id}")
    public Job get(@PathVariable UUID id) {
        return repo.findById(id).orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND));
    }

    @GetMapping
    public List<Job> list(@RequestParam(required = false) String status,
                          @RequestParam(defaultValue = "50") int limit) {
        return repo.list(status, Math.min(Math.max(limit, 1), 500));
    }
}
