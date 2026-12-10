package dev.ksree.scheduler;

public interface JobHandler {
    String type();

    /** Throw to signal failure. Handlers must be idempotent: delivery is at-least-once. */
    void handle(Job job) throws Exception;
}
