package dev.ksree.scheduler;

import static org.assertj.core.api.Assertions.assertThat;

import dev.ksree.scheduler.DagValidator.Edge;
import dev.ksree.scheduler.WorkflowRepository.TaskSpec;
import dev.ksree.scheduler.messaging.KafkaSenderImpl;
import dev.ksree.scheduler.messaging.SagaCompensationConsumer;
import dev.ksree.scheduler.saga.SagaRepository;
import dev.ksree.scheduler.saga.SagaStep;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.KafkaMessageListenerContainer;
import org.springframework.kafka.listener.MessageListener;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.ContainerTestUtils;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.context.TestPropertySource;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * End-to-end integration test verifying real Apache Kafka producer & consumer flows.
 * Uses an in-JVM EmbeddedKafka broker so tests run self-contained.
 */
@EmbeddedKafka(partitions = 1, topics = {"task.dispatch", "saga.compensate"})
@TestPropertySource(properties = {
        "kafka.enabled=true",
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}"
})
class KafkaIntegrationTest extends PostgresTestBase {

    @Autowired
    EmbeddedKafkaBroker embeddedKafka;

    @Autowired
    KafkaSenderImpl kafkaSender;

    @Autowired
    SagaRepository sagaRepo;

    @Autowired
    SagaCompensationConsumer sagaConsumer;

    @Autowired
    WorkflowRepository workflows;

    @Autowired
    TransactionTemplate tx;

    @Test
    void realKafkaProducerAndConsumerEndToEnd() throws Exception {
        // Set up a test consumer on the embedded broker
        Map<String, Object> consumerProps = KafkaTestUtils.consumerProps("test-group", "true", embeddedKafka);
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

        DefaultKafkaConsumerFactory<String, String> cf = new DefaultKafkaConsumerFactory<>(consumerProps);
        ContainerProperties containerProps = new ContainerProperties("task.dispatch");
        BlockingQueue<ConsumerRecord<String, String>> records = new LinkedBlockingQueue<>();
        KafkaMessageListenerContainer<String, String> container = new KafkaMessageListenerContainer<>(cf, containerProps);
        container.setupMessageListener((MessageListener<String, String>) records::add);
        container.start();
        ContainerTestUtils.waitForAssignment(container, embeddedKafka.getPartitionsPerTopic());

        try {
            // Send real message over the wire using KafkaSenderImpl
            UUID jobId = UUID.randomUUID();
            String payload = "{\"jobId\":\"" + jobId + "\",\"workflowId\":\"" + UUID.randomUUID() + "\"}";
            kafkaSender.send("task.dispatch", payload);

            // Assert received from real Kafka broker
            ConsumerRecord<String, String> received = records.poll(10, TimeUnit.SECONDS);
            assertThat(received).isNotNull();
            assertThat(received.topic()).isEqualTo("task.dispatch");
            assertThat(received.value()).contains(jobId.toString());
        } finally {
            container.stop();
        }
    }

    @Test
    void builtInSagaCompensationHandlersAreWiredAsSpringBeans() {
        UUID wf = workflows.create("kafka-saga-beans",
                List.of(
                        new TaskSpec("pay", "echo", null, 1, 0, null, "refund_payment"),
                        new TaskSpec("inv", "echo", null, 1, 0, null, "release_inventory")),
                List.of(new Edge("pay", "inv")));

        List<SagaStep> steps = sagaRepo.findAll(wf);
        assertThat(steps).hasSize(2);
        for (SagaStep step : steps) {
            tx.executeWithoutResult(s -> sagaRepo.markCompleted(step.jobId()));
            sagaRepo.beginCompensation(step.id());
            String payload = String.format(
                    "{\"stepId\":\"%s\",\"workflowId\":\"%s\",\"jobId\":\"%s\",\"compensationType\":\"%s\",\"attempt\":1}",
                    step.id(), wf, step.jobId(), step.compensationType());
            sagaConsumer.onCompensate(payload);
        }

        assertThat(sagaRepo.findAll(wf)).allMatch(s -> "COMPENSATED".equals(s.status()));
    }
}
