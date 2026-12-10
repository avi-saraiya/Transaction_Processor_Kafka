package com.example.ftp.api;

import com.example.ftp.events.Topics;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.config.TopicBuilder;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * Real PostgreSQL and Kafka for integration tests, using the same images as docker-compose.
 * {@code @ServiceConnection} points the DataSource and the Kafka clients at the containers.
 * Spring caches the test context, so all test classes with the same configuration share them.
 */
@TestConfiguration(proxyBeanMethods = false)
public class TestcontainersConfiguration {

    @Bean
    @ServiceConnection
    PostgreSQLContainer postgres() {
        return new PostgreSQLContainer("postgres:17.12-alpine");
    }

    @Bean
    @ServiceConnection
    KafkaContainer kafka() {
        return new KafkaContainer("apache/kafka:4.2.2");
    }

    /** Same topic layout as scripts/create-topics.sh. Spring's KafkaAdmin creates it at start-up. */
    @Bean
    NewTopic transactionsCreated() {
        return TopicBuilder.name(Topics.TRANSACTIONS_CREATED).partitions(3).replicas(1).build();
    }
}
