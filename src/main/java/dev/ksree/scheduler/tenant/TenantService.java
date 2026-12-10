package dev.ksree.scheduler.tenant;

import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Multi-tenancy isolation, quotas, and concurrency enforcement.
 */
@Service
public class TenantService {

    public record TenantPolicy(
            String tenantId,
            int maxConcurrentTasks,
            int rateLimitRps,
            int maxQueuedTasks) {}

    private final NamedParameterJdbcTemplate jdbc;
    // Simple sliding-window rate limiting tracking per tenant: tenantId -> (windowTimestamp, count)
    private final Map<String, AtomicInteger> currentRpsCounters = new ConcurrentHashMap<>();
    private final Map<String, Long> currentRpsWindow = new ConcurrentHashMap<>();

    public TenantService(NamedParameterJdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @Transactional
    public void setPolicy(String tenantId, int maxConcurrent, int rateLimitRps, int maxQueued) {
        jdbc.update("""
                INSERT INTO tenant_policies (tenant_id, max_concurrent_tasks, rate_limit_rps, max_queued_tasks, updated_at)
                VALUES (:tenant, :concurrent, :rps, :queued, now())
                ON CONFLICT (tenant_id) DO UPDATE
                SET max_concurrent_tasks = :concurrent, rate_limit_rps = :rps,
                    max_queued_tasks = :queued, updated_at = now()
                """, new MapSqlParameterSource()
                .addValue("tenant", tenantId)
                .addValue("concurrent", maxConcurrent)
                .addValue("rps", rateLimitRps)
                .addValue("queued", maxQueued));
    }

    public Optional<TenantPolicy> getPolicy(String tenantId) {
        return jdbc.query("""
                SELECT tenant_id, max_concurrent_tasks, rate_limit_rps, max_queued_tasks
                FROM tenant_policies
                WHERE tenant_id = :tenant
                """, new MapSqlParameterSource("tenant", tenantId),
                (rs, i) -> new TenantPolicy(
                        rs.getString("tenant_id"),
                        rs.getInt("max_concurrent_tasks"),
                        rs.getInt("rate_limit_rps"),
                        rs.getInt("max_queued_tasks"))).stream().findFirst();
    }

    public boolean canClaim(String tenantId) {
        if (tenantId == null || "default".equals(tenantId)) return true;
        Optional<TenantPolicy> policyOpt = getPolicy(tenantId);
        if (policyOpt.isEmpty()) return true;

        TenantPolicy policy = policyOpt.get();
        Integer running = jdbc.queryForObject("""
                SELECT count(*) FROM jobs
                WHERE tenant_id = :tenant AND status = 'RUNNING'
                """, new MapSqlParameterSource("tenant", tenantId), Integer.class);

        return running != null && running < policy.maxConcurrentTasks();
    }

    public boolean allowRequest(String tenantId) {
        if (tenantId == null || "default".equals(tenantId)) return true;
        Optional<TenantPolicy> policyOpt = getPolicy(tenantId);
        if (policyOpt.isEmpty()) return true;

        int limit = policyOpt.get().rateLimitRps();
        long nowSec = System.currentTimeMillis() / 1000;

        currentRpsWindow.compute(tenantId, (k, old) -> {
            if (old == null || old != nowSec) {
                currentRpsCounters.put(tenantId, new AtomicInteger(0));
                return nowSec;
            }
            return old;
        });

        int current = currentRpsCounters.get(tenantId).incrementAndGet();
        return current <= limit;
    }
}
