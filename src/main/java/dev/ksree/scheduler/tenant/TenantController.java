package dev.ksree.scheduler.tenant;

import dev.ksree.scheduler.tenant.TenantService.TenantPolicy;
import java.util.Map;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/api/v1/tenants")
public class TenantController {

    public record PolicyRequest(int maxConcurrentTasks, int rateLimitRps, int maxQueuedTasks) {}

    private final TenantService tenantService;

    public TenantController(TenantService tenantService) {
        this.tenantService = tenantService;
    }

    @PostMapping("/{tenantId}/policy")
    public ResponseEntity<Map<String, Object>> setPolicy(
            @PathVariable String tenantId,
            @RequestBody PolicyRequest req) {
        tenantService.setPolicy(tenantId, req.maxConcurrentTasks(), req.rateLimitRps(), req.maxQueuedTasks());
        return ResponseEntity.ok(Map.of("status", "CONFIGURED", "tenantId", tenantId));
    }

    @GetMapping("/{tenantId}/policy")
    public TenantPolicy getPolicy(@PathVariable String tenantId) {
        return tenantService.getPolicy(tenantId)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "No policy found for tenant " + tenantId));
    }
}
