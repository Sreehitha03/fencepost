package dev.ksree.scheduler.outbox;

/**
 * Thin abstraction over the Kafka send operation.
 *
 * <p>The real implementation ({@link KafkaSenderImpl}) uses Spring's {@code KafkaTemplate}.
 * Tests supply a lambda or a recording stub instead, so no Kafka broker is needed in the test suite.
 *
 * <p>The contract: {@code send} must be synchronous (or block until the broker acknowledges).
 * If it throws, {@link OutboxPublisher} leaves the row unpublished and retries on the next tick.
 */
@FunctionalInterface
public interface KafkaSender {
    /**
     * Send {@code payload} to {@code topic}.
     *
     * @throws RuntimeException if the send fails; the publisher will retry.
     */
    void send(String topic, String payload);
}
