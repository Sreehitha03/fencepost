package dev.ksree.scheduler;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Instant;
import java.util.UUID;

public record Job(
        UUID id,
        String queue,
        String type,
        JsonNode payload,
        String status,
        Instant runAt,
        int attempts,
        int maxAttempts,
        String lockedBy,
        Instant leaseExpiresAt,
        String lastError,
        String idempotencyKey,
        Instant createdAt,
        Instant updatedAt,
        Instant finishedAt,
        int priority,
        int basePriority,
        long fencingToken,
        String tenantId) {

    public Job(
            UUID id,
            String queue,
            String type,
            JsonNode payload,
            String status,
            Instant runAt,
            int attempts,
            int maxAttempts,
            String lockedBy,
            Instant leaseExpiresAt,
            String lastError,
            String idempotencyKey,
            Instant createdAt,
            Instant updatedAt,
            Instant finishedAt,
            int priority,
            int basePriority,
            long fencingToken) {
        this(
                id,
                queue,
                type,
                payload,
                status,
                runAt,
                attempts,
                maxAttempts,
                lockedBy,
                leaseExpiresAt,
                lastError,
                idempotencyKey,
                createdAt,
                updatedAt,
                finishedAt,
                priority,
                basePriority,
                fencingToken,
                "default");
    }

    public Job(
            UUID id,
            String queue,
            String type,
            JsonNode payload,
            String status,
            Instant runAt,
            int attempts,
            int maxAttempts,
            String lockedBy,
            Instant leaseExpiresAt,
            String lastError,
            String idempotencyKey,
            Instant createdAt,
            Instant updatedAt,
            Instant finishedAt,
            int priority,
            int basePriority) {
        this(
                id,
                queue,
                type,
                payload,
                status,
                runAt,
                attempts,
                maxAttempts,
                lockedBy,
                leaseExpiresAt,
                lastError,
                idempotencyKey,
                createdAt,
                updatedAt,
                finishedAt,
                priority,
                basePriority,
                attempts,
                "default");
    }
}
