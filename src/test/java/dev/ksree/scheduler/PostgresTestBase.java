package dev.ksree.scheduler;

import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;

/**
 * Tests run against a throw-away Postgres: a Testcontainers one by default, or, when Docker isn't available,
 * a local database named by TEST_DB_URL (plus TEST_DB_USER / TEST_DB_PASSWORD).
 */
@SpringBootTest(properties = {
        "worker.enabled=false",
        "outbox.enabled=false",
        "saga.retry.enabled=false"
})
abstract class PostgresTestBase {

    private static PostgreSQLContainer<?> container;

    @DynamicPropertySource
    static synchronized void database(DynamicPropertyRegistry registry) {
        String url = System.getenv("TEST_DB_URL");
        if (url != null) {
            // Every test starts with TRUNCATE, so refuse anything that doesn't look like a test database.
            String dbName = url.substring(url.lastIndexOf('/') + 1).split("\\?")[0];
            if (!dbName.contains("test")) {
                throw new IllegalStateException(
                        "TEST_DB_URL must point at a database whose name contains 'test' (got '" + dbName + "')");
            }
            registry.add("spring.datasource.url", () -> url);
            registry.add("spring.datasource.username", () -> System.getenv().getOrDefault("TEST_DB_USER", "scheduler"));
            registry.add("spring.datasource.password", () -> System.getenv().getOrDefault("TEST_DB_PASSWORD", "scheduler"));
            return;
        }
        if (container == null) {
            try {
                container = new PostgreSQLContainer<>("postgres:16");
                container.start(); // stopped by Testcontainers' Ryuk when the JVM exits
                registry.add("spring.datasource.url", container::getJdbcUrl);
                registry.add("spring.datasource.username", container::getUsername);
                registry.add("spring.datasource.password", container::getPassword);
                return;
            } catch (Throwable t) {
                container = null;
                // Docker is not available: automatically fall back to local native PostgreSQL
                String fallbackUrl = "jdbc:postgresql://localhost:5432/scheduler_test";
                String fallbackUser = System.getProperty("user.name", "scheduler");
                registry.add("spring.datasource.url", () -> fallbackUrl);
                registry.add("spring.datasource.username", () -> fallbackUser);
                registry.add("spring.datasource.password", () -> "");
                return;
            }
        }
        registry.add("spring.datasource.url", container::getJdbcUrl);
        registry.add("spring.datasource.username", container::getUsername);
        registry.add("spring.datasource.password", container::getPassword);
    }

    @Autowired
    protected JdbcTemplate jdbc;

    @Autowired
    protected JobRepository repo;

    @BeforeEach
    void clean() {
        jdbc.execute("TRUNCATE workflows, jobs, outbox_events, processed_events, saga_steps, workers, "
                + "ai_task_metadata, tool_audit_log, workflow_budgets, approvals, tenant_policies CASCADE");
    }
}
