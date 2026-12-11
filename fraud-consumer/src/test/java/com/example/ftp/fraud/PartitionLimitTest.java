package com.example.ftp.fraud;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.List;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.KafkaMessageListenerContainer;
import org.springframework.test.context.TestPropertySource;

/**
 * Scaling within a consumer group is capped by the partition count. With 4 consumers and 3
 * partitions, each partition is owned by exactly one consumer, so one consumer gets NOTHING.
 */
@FraudIntegrationTest
@TestPropertySource(properties = "spring.kafka.listener.concurrency=4")
class PartitionLimitTest {

    @Autowired KafkaListenerEndpointRegistry registry;

    @Test
    void fourthConsumerInGroupWithThreePartitionsIsIdle() {
        var concurrent = (ConcurrentMessageListenerContainer<?, ?>) registry.getListenerContainers().iterator().next();
        List<? extends KafkaMessageListenerContainer<?, ?>> consumers = concurrent.getContainers();
        assertThat(consumers).hasSize(4);

        // Wait for the SETTLED assignment. With the cooperative-sticky assignor the first consumer to
        // join briefly owns all 3 partitions, and incremental rebalances then spread them out. Waiting
        // only for "3 assigned in total" passed in that transient state (a real flaky failure).
        await().atMost(Duration.ofSeconds(60)).until(() ->
                consumers.stream().filter(c -> assigned(c).size() == 1).count() == 3
                        && consumers.stream().mapToInt(c -> assigned(c).size()).sum() == 3);

        assertThat(consumers.stream().filter(c -> assigned(c).isEmpty()).count())
                .as("consumers with no partition").isEqualTo(1);
        assertThat(consumers.stream().filter(c -> assigned(c).size() == 1).count()).isEqualTo(3);
    }

    private static java.util.Collection<TopicPartition> assigned(KafkaMessageListenerContainer<?, ?> c) {
        var partitions = c.getAssignedPartitions();
        return partitions == null ? List.of() : partitions;
    }
}
