package dev.ksree.scheduler;

import static org.assertj.core.api.Assertions.assertThat;

import dev.ksree.scheduler.tenant.TenantService;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

class TenantIsolationTest extends PostgresTestBase {

    @Autowired
    TenantService tenantService;

    @Test
    void workersOnlyClaimJobsForTheirAssignedTenant() {
        // Submit 2 jobs for Tenant Alpha, 2 jobs for Tenant Beta
        UUID a1 = repo.submit("default", "echo", null, null, 1, 0, "alpha");
        UUID a2 = repo.submit("default", "echo", null, null, 1, 0, "alpha");
        UUID b1 = repo.submit("default", "echo", null, null, 1, 0, "beta");
        UUID b2 = repo.submit("default", "echo", null, null, 1, 0, "beta");

        // Worker for Alpha claims up to 10 jobs
        List<Job> alphaClaimed = repo.claim("worker-alpha", 10, 30, "alpha");
        assertThat(alphaClaimed).extracting(Job::id).containsExactlyInAnyOrder(a1, a2);
        assertThat(alphaClaimed).extracting(Job::tenantId).containsOnly("alpha");

        // Worker for Beta claims up to 10 jobs
        List<Job> betaClaimed = repo.claim("worker-beta", 10, 30, "beta");
        assertThat(betaClaimed).extracting(Job::id).containsExactlyInAnyOrder(b1, b2);
        assertThat(betaClaimed).extracting(Job::tenantId).containsOnly("beta");
    }

    @Test
    void tenantConcurrencyLimitIsEnforced() {
        tenantService.setPolicy("tenant-capped", 1, 100, 1000);

        // Before any jobs run
        assertThat(tenantService.canClaim("tenant-capped")).isTrue();

        // One job running
        UUID id = repo.submit("default", "echo", null, null, 1, 0, "tenant-capped");
        List<Job> claimed1 = repo.claim("worker-1", 1, 30, "tenant-capped");
        assertThat(claimed1).hasSize(1);

        // Reached max concurrency of 1
        assertThat(tenantService.canClaim("tenant-capped")).isFalse();

        // Second job submitted for same tenant cannot be claimed while limit is saturated
        UUID id2 = repo.submit("default", "echo", null, null, 1, 0, "tenant-capped");
        List<Job> secondClaim = repo.claim("worker-2", 1, 30, "tenant-capped");
        assertThat(secondClaim).isEmpty();

        // Complete the first job
        repo.complete(id, "worker-1", 1);

        // Can claim again
        assertThat(tenantService.canClaim("tenant-capped")).isTrue();
        List<Job> thirdClaim = repo.claim("worker-2", 1, 30, "tenant-capped");
        assertThat(thirdClaim).extracting(Job::id).containsExactly(id2);
    }

    @Test
    void workerOnlyClaimsMatchingTaskTypes() {
        UUID echoId = repo.submit("default", "echo", null, null, 1, 0, "default");
        UUID failId = repo.submit("default", "fail", null, null, 1, 0, "default");

        // Worker only handling 'echo'
        List<Job> echoClaimed = repo.claim("w-echo", 5, 30, null, List.of("echo"));
        assertThat(echoClaimed).extracting(Job::id).containsExactly(echoId);

        // Worker only handling 'fail'
        List<Job> failClaimed = repo.claim("w-fail", 5, 30, null, List.of("fail"));
        assertThat(failClaimed).extracting(Job::id).containsExactly(failId);
    }

    @Test
    void tenantRateLimitingRejectsSpikes() {
        // 2 requests per second allowed
        tenantService.setPolicy("throttled", 10, 2, 100);

        assertThat(tenantService.allowRequest("throttled")).isTrue();
        assertThat(tenantService.allowRequest("throttled")).isTrue();
        // 3rd request in same second should be throttled
        assertThat(tenantService.allowRequest("throttled")).isFalse();
    }
}
